use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use prost::Message;
use serde::{Deserialize, Serialize};
use temporal_persistence::manager::execution::{
    UpdateWorkflowExecutionRequest, WorkflowMutableState,
};
use temporal_persistence::manager::history::AppendHistoryNodesRequest;
use temporal_persistence::manager::history_branch::parse_history_branch;
use temporal_proto::temporal::api::common::v1::{Payload, Payloads};
use temporal_proto::temporal::api::enums::v1::{WorkflowExecutionStatus, WorkflowTaskFailedCause};
use temporal_proto::temporal::server::api::history::v1::VersionHistoryItem;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

const MAX_STAGED_HISTORIES: usize = 4;

#[derive(Deserialize, Serialize)]
struct ImportToken {
    #[serde(rename = "ExistsInDB")]
    exists: bool,
    #[serde(rename = "DBRecordVersion")]
    version: i64,
    #[serde(rename = "DBHistorySize")]
    size: i64,
    #[serde(rename = "MutableStateRow")]
    row: String,
}

fn invalid_token() -> Error {
    Error::invalid_argument("Invalid import token.")
}

fn decode_state(token: &ImportToken, key: &WorkflowKey) -> Result<WorkflowMutableState> {
    if token.version < 1
        || token.size < 0
        || (!token.exists && (token.version != 1 || token.size != 0))
    {
        return Err(invalid_token());
    }
    let bytes = STANDARD.decode(&token.row).map_err(|_| invalid_token())?;
    let row = pb::WorkflowMutableState::decode(bytes.as_slice()).map_err(|_| invalid_token())?;
    let info = row.execution_info.ok_or_else(invalid_token)?;
    let state = row.execution_state.ok_or_else(invalid_token)?;
    if info.namespace_id != key.namespace_id
        || info.workflow_id != key.workflow_id
        || state.run_id != key.run_id
        || row.next_event_id <= 1
        || !row.buffered_events.is_empty()
        || !row.chasm_nodes.is_empty()
    {
        return Err(invalid_token());
    }
    let histories = info.version_histories.as_ref().ok_or_else(invalid_token)?;
    let current = version_history::current(histories)?;
    let branch = parse_history_branch(&current.branch_token)?;
    if !token.exists {
        let staged = histories.histories.as_slice();
        let current_index = histories.current_version_history_index as usize;
        if staged.len() > MAX_STAGED_HISTORIES || current_index != staged.len() - 1 {
            return Err(invalid_token());
        }
        let mut ids = std::collections::HashSet::new();
        for (position, child) in staged.iter().enumerate() {
            let physical = parse_history_branch(&child.branch_token)?;
            if physical.tree_id != key.run_id || !ids.insert(physical.branch_id.clone()) {
                return Err(invalid_token());
            }
            if position == 0 {
                if !physical.ancestors.is_empty() {
                    return Err(invalid_token());
                }
                continue;
            }
            let previous = &staged[..position];
            let (ancestor, index) = version_history::find_lca_item_and_index(
                previous.iter().map(|entry| entry.items.as_slice()),
                &child.items,
            )
            .map_err(|_| invalid_token())?;
            let local = &staged[index as usize];
            let parent = parse_history_branch(&local.branch_token)?;
            let (range, prefix) = physical.ancestors.split_last().ok_or_else(invalid_token)?;
            let begin = prefix.last().map_or(1, |prior| prior.end_node_id);
            if parent.ancestors.as_slice() != prefix
                || range.branch_id != parent.branch_id
                || range.begin_node_id != begin
                || ancestor.event_id < begin
                || ancestor.event_id >= version_history::last_item(local)?.event_id
                || ancestor.event_id >= version_history::last_item(child)?.event_id
                || range.end_node_id != ancestor.event_id + 1
                || version_history::copy_until_lca(local, &ancestor)?.items
                    != version_history::copy_until_lca(child, &ancestor)?.items
            {
                return Err(invalid_token());
            }
        }
    }
    if branch.tree_id != key.run_id
        || version_history::last_item(current)?.event_id != row.next_event_id - 1
    {
        return Err(invalid_token());
    }
    macro_rules! stored {
        ($items:expr) => {
            $items
                .into_iter()
                .map(|(id, value)| (id, Stored::new(value)))
                .collect()
        };
    }
    Ok(WorkflowMutableState {
        execution_info: Stored::new(info),
        execution_state: Stored::new(state),
        next_event_id: row.next_event_id,
        activity_infos: stored!(row.activity_infos),
        timer_infos: stored!(row.timer_infos),
        child_execution_infos: stored!(row.child_execution_infos),
        request_cancel_infos: stored!(row.request_cancel_infos),
        signal_infos: stored!(row.signal_infos),
        signal_requested_ids: row.signal_requested_ids.into_iter().collect(),
        checksum: row.checksum,
        ..Default::default()
    })
}

impl WorkflowApi {
    fn suppress_import(
        &self,
        loser: &mut MutableState,
        winner: &MutableState,
    ) -> Result<TransactionPolicy> {
        if !loser.is_running() {
            return Ok(TransactionPolicy::Passive);
        }
        let shard = self.shard()?;
        let version = loser.last_write_version()?;
        if shard.cluster_name_for_failover_version(true, version) != shard.current_cluster_name() {
            loser.update_state_status(State::Zombie, WorkflowExecutionStatus::Running)?;
            return Ok(TransactionPolicy::Passive);
        }
        loser.update_current_version(version, true)?;
        if let Some(task) = loser.started_workflow_task() {
            loser.force_fail_workflow_task(task, WorkflowTaskFailedCause::FailoverCloseCommand)?;
        }
        let winner_version = clock(winner)?.0;
        let details = Payloads {
            payloads: vec![Payload {
                metadata: [("encoding".to_owned(), b"json/plain".to_vec().into())].into(),
                data: format!(r#""terminated by version: {winner_version}""#)
                    .into_bytes()
                    .into(),
                ..Default::default()
            }],
        };
        loser.terminate_workflow(
            "Terminate Workflow Due To Version Conflict.",
            Some(details),
            "history-service",
            false,
            Vec::new(),
        )?;
        Ok(TransactionPolicy::Active)
    }

    async fn lock_import(
        &self,
        key: &WorkflowKey,
        lookup: &WorkflowKeyRequest,
        commit: bool,
    ) -> Result<(Lease, Option<Lease>, bool)> {
        let shard = self.shard()?;
        let acquire = |id| {
            self.cache
                .acquire(id, workflow_archetype_id(), Priority::High)
        };
        if !commit {
            return Ok((acquire(key.clone()).await?, None, false));
        }
        let current = match shard.get_current_execution(lookup.clone()).await {
            Ok(current) => current.run_id,
            Err(error) if is_not_found(&error) => String::new(),
            Err(error) => return Err(error),
        };
        if current.is_empty() || current == key.run_id {
            let target = acquire(key.clone()).await?;
            // Another caller may have committed this token while we waited.
            // Classify replay using ownership observed under the target lease.
            let is_current = match shard.get_current_execution(lookup.clone()).await {
                Ok(owner) if owner.run_id == key.run_id => true,
                Err(error) if current.is_empty() && is_not_found(&error) => false,
                Ok(_) => return Err(Error::unavailable("import current run changed")),
                Err(error) => return Err(error),
            };
            return Ok((target, None, is_current));
        }
        let other = WorkflowKey::new(&key.namespace_id, &key.workflow_id, &current);
        let (target, mut incumbent) = if *key < other {
            (acquire(key.clone()).await?, acquire(other).await?)
        } else {
            let prior = acquire(other).await?;
            (acquire(key.clone()).await?, prior)
        };
        if shard.get_current_execution(lookup.clone()).await?.run_id != current {
            return Err(Error::unavailable("import current run changed"));
        }
        let settings = (self.settings)(&key.namespace_id);
        if !matches!(incumbent.load(shard, settings).await?, Start::Ready) {
            return Err(Error::unavailable("import current run needs failover"));
        }
        Ok((target, Some(incumbent), false))
    }

    pub async fn import_workflow_execution(
        &self,
        request: api::ImportWorkflowExecutionRequest,
    ) -> Result<api::ImportWorkflowExecutionResponse> {
        let key = key(request.namespace_id, request.execution)?;
        if key.workflow_id.is_empty() {
            return Err(Error::invalid_argument("WorkflowId is not set on request."));
        }
        if key.run_id.is_empty() {
            return Err(Error::invalid_argument("RunId is not valid UUID."));
        }
        let shard = self.shard()?;
        if !shard.services().clusters.is_global_namespace_enabled() {
            return Err(Error::NotPorted(
                "ImportWorkflowExecution must be used in global namespace mode",
            ));
        }
        if request.history_batches.is_empty() && request.token.is_empty() {
            return Err(Error::invalid_argument(
                "ImportWorkflowExecution cannot import empty history events",
            ));
        }
        let namespace = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let settings = (self.settings)(&key.namespace_id);
        let lookup = WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            archetype_id: workflow_archetype_id(),
        };
        let (mut lease, mut incumbent, is_current) = self
            .lock_import(&key, &lookup, request.history_batches.is_empty())
            .await?;
        let mut record = match shard.get_workflow_execution(lookup.clone()).await {
            Err(error) if is_not_found(&error) => None,
            Err(error) => return Err(error),
            Ok(record) => Some(record),
        };
        let mut batches = Vec::new();
        for mut blob in request.history_batches {
            if blob.encoding_type == 0 {
                blob.encoding_type = 1;
            }
            let batch = deserialize_stored_events(&blob.try_into()?)?;
            if batch.is_empty() {
                return Err(Error::invalid_argument("event slice is empty"));
            }
            batches.push(batch);
        }
        // Go's mutable state initializer flushes the live branch before it
        // captures the record version and history size for the first token.
        if request.token.is_empty()
            && record
                .as_ref()
                .is_some_and(|db| !db.state.buffered_events.is_empty())
        {
            let start = lease.load(shard.clone(), settings.clone()).await?;
            if !matches!(start, Start::Ready) {
                return Err(Error::unavailable("import run needs failover"));
            }
            let live = lease.state().expect("loaded");
            let version = live.last_write_version()?;
            let cluster = shard.cluster_name_for_failover_version(true, version);
            if cluster != shard.current_cluster_name() {
                return Err(Error::internal(
                    "Workflow encountered workflow with buffered events but last write not from current cluster",
                ));
            }
            live.update_current_version(version, true)?;
            if let Some(task) = live.started_workflow_task() {
                live.force_fail_workflow_task(task, WorkflowTaskFailedCause::FailoverCloseCommand)?;
            }
            live.schedule_workflow_task()?;
            lease = lease
                .persist(
                    shard.as_ref(),
                    Write::Update(UpdateWorkflowMode::UpdateCurrent),
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?;
            record = Some(shard.get_workflow_execution(lookup.clone()).await?);
        }
        let token = if request.token.is_empty() {
            ImportToken {
                exists: record.is_some(),
                version: record.as_ref().map_or(1, |db| db.db_record_version),
                size: record
                    .as_ref()
                    .map_or(0, |db| history_size(&db.state.execution_info)),
                row: String::new(),
            }
        } else {
            serde_json::from_slice(&request.token).map_err(|_| invalid_token())?
        };
        if token.exists != record.is_some() && (token.exists || !batches.is_empty()) {
            return Err(invalid_token());
        }
        let mut state = if !request.token.is_empty() {
            MutableState::from_record(
                shard.clone(),
                settings.clone(),
                namespace.clone(),
                decode_state(&token, &key)?,
                token.version,
            )?
        } else if let Some(db) = record.take() {
            MutableState::from_record(
                shard.clone(),
                settings.clone(),
                namespace.clone(),
                db.state,
                db.db_record_version,
            )?
        } else {
            let first = &batches[0][0];
            if first.event_type() != EventType::WorkflowExecutionStarted {
                return Err(Error::internal(
                    "mutable state is brand new, but events are not imported from beginning",
                ));
            }
            MutableState::new(
                shard.clone(),
                settings.clone(),
                namespace.clone(),
                &key.workflow_id,
                &key.run_id,
                crate::time::time_value(first.event_time.as_ref()),
            )
        };
        state.provide_namespace(
            crate::error::NamespaceKey::Id(key.namespace_id.clone()),
            Ok(namespace.clone()),
        )?;
        if batches.is_empty() {
            if !token.exists && record.is_some() {
                if is_current {
                    return Err(
                        ServiceError::already_exists("duplicate task, completing it").into(),
                    );
                }
                if let Some(prior) = incumbent.as_mut()
                    && !wins(&state, prior.state().expect("loaded"))?
                {
                    return Ok(Default::default());
                }
                return Err(Error::unavailable("import run already exists"));
            }
            if let Some(mut db) = record {
                let staged_histories = state
                    .execution_info()
                    .version_histories
                    .as_ref()
                    .ok_or_else(invalid_token)?;
                let incoming = version_history::current(staged_histories)?;
                let persisted_size = history_size(&db.state.execution_info);
                let histories = db
                    .state
                    .execution_info
                    .version_histories
                    .as_mut()
                    .ok_or_else(invalid_token)?;
                match version_history::compare(incoming, version_history::current(histories)?)? {
                    std::cmp::Ordering::Equal => return Ok(Default::default()),
                    std::cmp::Ordering::Less => {
                        version_history::add(histories, incoming.clone())?;
                        let delta = history_size(state.execution_info())
                            .checked_sub(token.size)
                            .filter(|size| *size >= 0)
                            .ok_or_else(invalid_token)?;
                        history_size(&db.state.execution_info)
                            .checked_add(delta)
                            .ok_or_else(invalid_token)?;
                        state = MutableState::from_record(
                            shard.clone(),
                            settings,
                            namespace.clone(),
                            db.state,
                            db.db_record_version,
                        )?;
                        state.provide_namespace(
                            crate::error::NamespaceKey::Id(key.namespace_id.clone()),
                            Ok(namespace),
                        )?;
                        state.add_history_size(delta);
                        let (snapshot, _) = state
                            .close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
                        shard.set_workflow_execution(temporal_persistence::manager::execution::SetWorkflowExecutionRequest {
                            shard_id: shard.shard_id(),
                            range_id: 0,
                            archetype_id: workflow_archetype_id(),
                            set_workflow_snapshot: snapshot,
                        }).await?;
                    }
                    std::cmp::Ordering::Greater => {
                        if db.db_record_version == token.version
                            && !staged_histories.histories.starts_with(&histories.histories)
                        {
                            // A duplicate first page can resume on the persisted branch.
                            // Appending its suffix advances the current version endpoint
                            // in place. Compare the entire inventory at the old endpoint.
                            let current = version_history::current(histories)?;
                            let last = version_history::last_item(current)?;
                            if staged_histories.current_version_history_index
                                != histories.current_version_history_index
                                || staged_histories.histories.len() != histories.histories.len()
                                || version_history::last_item(incoming)?.event_id <= last.event_id
                                || token.size != persisted_size
                            {
                                return Err(invalid_token());
                            }
                            let mut prefix = staged_histories.clone();
                            let index = prefix.current_version_history_index as usize;
                            prefix.histories[index].items =
                                version_history::copy_until_lca(incoming, &last)
                                    .map_err(|_| invalid_token())?
                                    .items;
                            if prefix != *histories {
                                return Err(invalid_token());
                            }
                        }
                        let mut mode = ConflictResolveWorkflowMode::UpdateCurrent;
                        let mut mutation = None;
                        let mut previous = Vec::new();
                        let mut policy = TransactionPolicy::Passive;
                        state
                            .refresh_tasks(&updates::loader(shard.as_ref()), false)
                            .await?;
                        if let Some(prior) = incumbent.as_mut() {
                            let old = prior.state().expect("loaded");
                            if wins(&state, old)? {
                                let old_policy = self.suppress_import(old, &state)?;
                                let (change, events) =
                                    old.close_transaction_as_mutation(old_policy, None)?;
                                previous = events;
                                mutation = Some(change);
                            } else {
                                policy = self.suppress_import(&mut state, old)?;
                                mode = ConflictResolveWorkflowMode::BypassCurrent;
                            }
                        } else if !is_current {
                            return Err(Error::unavailable("import current run missing"));
                        }
                        let (snapshot, events) =
                            state.close_transaction_as_snapshot(policy, None)?;
                        shard
                            .conflict_resolve_workflow_execution(
                                ConflictResolveWorkflowExecutionRequest {
                                    shard_id: shard.shard_id(),
                                    range_id: 0,
                                    archetype_id: workflow_archetype_id(),
                                    mode,
                                    reset_workflow_snapshot: snapshot,
                                    reset_workflow_events: events,
                                    new_workflow_snapshot: None,
                                    new_workflow_events: Vec::new(),
                                    current_workflow_mutation: mutation,
                                    current_workflow_events: previous,
                                },
                            )
                            .await?;
                        if let Some(prior) = incumbent.as_mut()
                            && mode == ConflictResolveWorkflowMode::UpdateCurrent
                        {
                            prior.notify();
                        }
                    }
                }
                lease.install(state)?;
                lease.notify();
                return Ok(Default::default());
            }
            let events = updates::loader(shard.as_ref());
            state.refresh_tasks(&events, false).await?;
            let mut policy = TransactionPolicy::Passive;
            let (mode, previous_run_id, previous_last_write_version) = match incumbent.as_mut() {
                Some(prior) => {
                    let old = prior.state().expect("loaded");
                    if wins(&state, old)? {
                        if old.is_running() {
                            let old_policy = self.suppress_import(old, &state)?;
                            let (mutation, previous) =
                                old.close_transaction_as_mutation(old_policy, None)?;
                            let (snapshot, events) =
                                state.close_transaction_as_snapshot(policy, None)?;
                            shard
                                .update_workflow_execution(UpdateWorkflowExecutionRequest {
                                    shard_id: shard.shard_id(),
                                    range_id: 0,
                                    archetype_id: workflow_archetype_id(),
                                    mode: UpdateWorkflowMode::UpdateCurrent,
                                    check_run_already_exists: true,
                                    update_workflow_mutation: mutation,
                                    update_workflow_events: previous,
                                    new_workflow_snapshot: Some(snapshot),
                                    new_workflow_events: events,
                                })
                                .await?;
                            prior.notify();
                            lease.install(state)?;
                            lease.notify();
                            return Ok(Default::default());
                        }
                        (
                            CreateWorkflowMode::UpdateCurrent,
                            old.workflow_key().run_id,
                            old.last_write_version()?,
                        )
                    } else {
                        policy = self.suppress_import(&mut state, old)?;
                        (CreateWorkflowMode::BypassCurrent, String::new(), 0)
                    }
                }
                None => (CreateWorkflowMode::BrandNew, String::new(), 0),
            };
            lease.install(state)?;
            let write = Write::Create {
                mode,
                previous_run_id,
                previous_last_write_version,
                check_run_already_exists: true,
            };
            lease
                .persist(shard.as_ref(), write, policy, None, WriteEffects::default())
                .await?
                .release()?;
            return Ok(Default::default());
        }
        let history = request.version_history.ok_or_else(invalid_token)?;
        // A resumed import already has a branch in its token, even before the
        // first execution row exists. Validate the batch before treating its
        // first event as a duplicate or reporting a gap.
        let first = &batches[0][0];
        let mut expected = first.event_id;
        for batch in &batches {
            let start = &batch[0];
            let mut next = start.event_id;
            for event in batch {
                if event.event_id != next || next == i64::MAX {
                    return Err(Error::invalid_argument("event ID mismatch"));
                }
                if event.version != start.version {
                    return Err(Error::invalid_argument("event version mismatch"));
                }
                next += 1;
            }
            if start.version != first.version {
                return Err(Error::invalid_argument("event version mismatch"));
            }
            if start.event_id != expected {
                return Err(Error::invalid_argument("event slices are not consecutive"));
            }
            expected = next;
        }
        if token.exists || !request.token.is_empty() {
            let histories = state
                .execution_info()
                .version_histories
                .as_ref()
                .ok_or_else(invalid_token)?;
            let (ancestor, index) = version_history::find_lca_item_and_index(
                histories
                    .histories
                    .iter()
                    .map(|branch| branch.items.as_slice()),
                &history.items,
            )?;
            if first.event_id <= ancestor.event_id {
                // Go scans batch starts on resume, then replays the whole request
                // if any batch is new. The first repeated batch fails the same
                // version-history check as a rebuild, before any durable write.
                if !request.token.is_empty()
                    && let Some(batch) = batches.iter().find(|b| b[0].event_id > ancestor.event_id)
                {
                    if batch[0].event_id != ancestor.event_id + 1 {
                        return Err(backfill::gap(
                            &key,
                            ancestor.event_id,
                            ancestor.version,
                            &batch[0],
                        ));
                    }
                    let mut branch = histories.histories[index as usize].clone();
                    let last = batches[0].last().ok_or_else(invalid_token)?;
                    version_history::add_or_update_item(
                        &mut branch,
                        &VersionHistoryItem {
                            event_id: last.event_id,
                            version: last.version,
                        },
                    )?;
                }
                return staged(&state, token, false);
            }
            if first.event_id != ancestor.event_id + 1 {
                return Err(backfill::gap(
                    &key,
                    ancestor.event_id,
                    ancestor.version,
                    first,
                ));
            }
            let local = &histories.histories[index as usize];
            if version_history::copy_until_lca(local, &ancestor)?.items
                != version_history::copy_until_lca(&history, &ancestor)?.items
                || state.has_buffered_events()
            {
                return Err(Error::NotPorted("incompatible import prefix"));
            }
            let staged_fork = !token.exists
                && histories.histories.len() < MAX_STAGED_HISTORIES
                && parse_history_branch(&local.branch_token)?
                    .ancestors
                    .last()
                    .is_none_or(|range| ancestor.event_id >= range.end_node_id)
                && ancestor.event_id < version_history::last_item(local)?.event_id;
            if request.token.is_empty() || staged_fork {
                state = self.rebuild_fork(&state, local, ancestor).await?;
            } else if index != histories.current_version_history_index
                || state.next_event_id() != first.event_id
            {
                return Err(Error::NotPorted("divergent import continuation"));
            }
        }
        if first.event_id != state.next_event_id() {
            return Err(Error::invalid_argument("event ID mismatch"));
        }
        for event in batches.iter().flatten() {
            if version_history::event_version(&history, event.event_id)? != first.version {
                return Err(Error::invalid_argument("event version mismatch"));
            }
        }
        state.apply_events(
            &uuid::Uuid::new_v4().to_string(),
            batches,
            NewRun::default(),
        )?;
        let (_, events) = state.close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
        for batch in events {
            let append = AppendHistoryNodesRequest {
                shard_id: shard.shard_id(),
                is_new_branch: batch.events[0].event_id == 1,
                info: build_garbage_cleanup_info(&key.namespace_id, &key.workflow_id, &key.run_id),
                branch_token: batch.branch_token,
                events: batch.events,
                prev_transaction_id: batch.prev_transaction_id,
                transaction_id: batch.transaction_id,
            };
            let size = shard
                .append_history_events(&key.namespace_id, append)
                .await?;
            state.add_history_size(size as i64);
        }
        staged(&state, token, true)
    }
}

fn clock(state: &MutableState) -> Result<(i64, i64)> {
    let version = if state.is_running() {
        state.last_write_version()?
    } else {
        state.close_version()?
    };
    Ok((version, state.execution_info().last_running_clock))
}

fn wins(incoming: &MutableState, current: &MutableState) -> Result<bool> {
    Ok(clock(incoming)? > clock(current)?)
}

fn history_size(info: &pb::WorkflowExecutionInfo) -> i64 {
    info.execution_stats
        .as_ref()
        .map_or(0, |stats| stats.history_size)
}

fn staged(
    state: &MutableState,
    mut token: ImportToken,
    events_applied: bool,
) -> Result<api::ImportWorkflowExecutionResponse> {
    let mut row = describe::record_to_proto(state.to_record());
    row.chasm_nodes.clear();
    token.row = STANDARD.encode(row.encode_to_vec());
    let token = serde_json::to_vec(&token).map_err(|err| Error::internal(err.to_string()))?;
    Ok(api::ImportWorkflowExecutionResponse {
        token: token.into(),
        events_applied,
    })
}
