//! Recovery for passive, same-version HistoryV2 gaps.
use super::*;
use temporal_client::AdminClient;
use temporal_common::error::ErrorKind;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;
use temporal_proto::temporal::server::api::{
    adminservice::v1 as admin, errordetails::v1::RetryReplicationFailure,
};

pub(super) async fn verify_replay(
    shard: &dyn ShardContext,
    key: &WorkflowKey,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
    successor: &NewRun,
    base: Option<&BaseExecutionInfo>,
) -> Result<()> {
    let mut lookup = WorkflowKeyRequest {
        shard_id: shard.shard_id(),
        namespace_id: key.namespace_id.clone(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
        archetype_id: workflow_archetype_id(),
    };
    let record = shard.get_workflow_execution(lookup.clone()).await?;
    let info = &record.state.execution_info;
    let local = version_history::current(
        info.version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("missing replay branch"))?,
    )?;
    let last = batches.last().unwrap().last().unwrap();
    let end = version_history::item(last.event_id, last.version);
    if base != info.base_execution_info.as_ref()
        || !version_history::contains_item(local, &end)
        || version_history::copy_until_lca(local, &end)?.items
            != version_history::copy_until_lca(remote, &end)?.items
    {
        return Err(Error::unavailable(
            "earlier epoch does not match persisted branch",
        ));
    }
    verify_stored_batches(shard, local, batches).await?;
    if !successor.history.is_empty() {
        if info.new_execution_run_id != successor.run_id {
            return Err(Error::unavailable("earlier epoch successor mismatch"));
        }
        lookup.run_id.clone_from(&successor.run_id);
        let child = shard.get_workflow_execution(lookup).await?;
        let branch = version_history::current(
            child
                .state
                .execution_info
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing replay successor branch"))?,
        )?;
        verify_stored_batches(shard, branch, std::slice::from_ref(&successor.history)).await?;
    }
    Ok(())
}

pub(super) async fn verify_stored_batches(
    shard: &dyn ShardContext,
    branch: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> Result<()> {
    let last = batches.last().unwrap().last().unwrap();
    if !version_history::contains_item(branch, &version_history::item(last.event_id, last.version))
    {
        return Err(Error::unavailable("earlier epoch not committed"));
    }
    let mut read = ReadHistoryBranchRequest {
        shard_id: shard.shard_id(),
        branch_token: branch.branch_token.to_vec(),
        min_event_id: batches[0][0].event_id,
        max_event_id: last.event_id + 1,
        page_size: 100,
        next_page_token: Vec::new(),
    };
    let mut expected = batches.iter().flatten();
    loop {
        let page = shard
            .services()
            .execution_manager
            .read_raw_history_branch(&read)
            .await?;
        for blob in page.history_event_blobs {
            for event in deserialize_stored_events(&blob)? {
                if expected.next() != Some(&event) {
                    return Err(Error::unavailable("earlier epoch event mismatch"));
                }
            }
        }
        read.next_page_token = page.next_page_token;
        if read.next_page_token.is_empty() {
            break;
        }
    }
    if expected.next().is_some() {
        return Err(Error::unavailable("incomplete earlier epoch history"));
    }
    Ok(())
}

pub(super) fn gap(key: &WorkflowKey, id: i64, version: i64, first: &HistoryEvent) -> Error {
    let message = if id == 0 {
        "Resend events due to missing mutable state"
    } else {
        "Resend events due to out of order delivery"
    };
    retry(key, id, version, first, message)
}

pub(super) fn retry(
    key: &WorkflowKey,
    id: i64,
    version: i64,
    first: &HistoryEvent,
    message: &'static str,
) -> Error {
    ServiceError::new(
        ErrorKind::RetryReplication(RetryReplicationFailure {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            start_event_id: id,
            start_event_version: version,
            end_event_id: first.event_id,
            end_event_version: first.version,
        }),
        message,
    )
    .into()
}

pub(super) enum Late {
    Continuation(String),
    Reset,
}

pub(super) async fn reusable_closed_root(
    shard: &dyn ShardContext,
    key: &WorkflowKey,
    version: i64,
    clock: i64,
) -> Result<Option<String>> {
    let mut request = WorkflowKeyRequest {
        shard_id: shard.shard_id(),
        namespace_id: key.namespace_id.clone(),
        workflow_id: key.workflow_id.clone(),
        run_id: String::new(),
        archetype_id: workflow_archetype_id(),
    };
    request.run_id = match shard.get_current_execution(request.clone()).await {
        Ok(current) if current.run_id != key.run_id => current.run_id,
        Ok(_) => return Ok(None),
        Err(error) if is_not_found(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    let record = shard.get_workflow_execution(request.clone()).await?;
    let info = &record.state.execution_info;
    let run = &record.state.execution_state;
    if run.state() != State::Completed
        || !matches!(
            run.status(),
            WorkflowExecutionStatus::Terminated
                | WorkflowExecutionStatus::Completed
                | WorkflowExecutionStatus::Failed
                | WorkflowExecutionStatus::Canceled
                | WorkflowExecutionStatus::TimedOut
        )
        || run.run_id != request.run_id
        || info.first_execution_run_id != request.run_id
        || info.original_execution_run_id != request.run_id
        || !info.new_execution_run_id.is_empty()
        || !info.successor_run_id.is_empty()
        || !info.parent_workflow_id.is_empty()
        || !info.transition_history.is_empty()
        || info.base_execution_info.is_some()
        || info.last_running_clock <= 0
        || clock <= info.last_running_clock
    {
        return Ok(None);
    }
    let Some(histories) = info.version_histories.as_ref() else {
        return Ok(None);
    };
    let branch = version_history::current(histories)?;
    if histories.histories.len() != 1
        || branch.items.len() != 1
        || branch.items[0].version != version
        || branch.items[0].event_id.checked_add(1) != Some(record.state.next_event_id)
    {
        return Ok(None);
    }
    Ok(Some(request.run_id))
}

// Walk from current toward the delayed run. The result is the immediate
// child the delayed run must close into, not necessarily the current run.
pub(super) async fn current_successor(
    shard: &dyn ShardContext,
    key: &WorkflowKey,
    chain: &str,
    version: i64,
    incoming_previous: Option<&str>,
) -> Result<Option<Late>> {
    checked_current_successor(
        shard,
        key,
        chain,
        version,
        incoming_previous,
        |_| true,
        |_, _, _, _| false,
    )
    .await
}

pub(super) async fn checked_current_successor(
    shard: &dyn ShardContext,
    key: &WorkflowKey,
    chain: &str,
    version: i64,
    incoming_previous: Option<&str>,
    valid_child: impl FnOnce(&WorkflowExecutionStartedEventAttributes) -> bool,
    allow_gap: impl Fn(
        bool,
        WorkflowExecutionStatus,
        &WorkflowExecutionInfo,
        &WorkflowExecutionStartedEventAttributes,
    ) -> bool,
) -> Result<Option<Late>> {
    let mut req = WorkflowKeyRequest {
        shard_id: shard.shard_id(),
        namespace_id: key.namespace_id.clone(),
        workflow_id: key.workflow_id.clone(),
        run_id: String::new(),
        archetype_id: workflow_archetype_id(),
    };
    let current = match shard.get_current_execution(req.clone()).await {
        Ok(current) => current,
        Err(err) if is_not_found(&err) => return Ok(None),
        Err(err) => return Err(err),
    };
    if current.run_id == key.run_id
        || chain.is_empty()
        || incoming_previous == Some(current.run_id.as_str())
    {
        return Ok(None);
    }
    let mut seen = std::collections::HashSet::new();
    let mut child = None;
    let mut missing_child_allowed = false;
    req.run_id = current.run_id;
    loop {
        if !seen.insert(req.run_id.clone()) || incoming_previous == Some(req.run_id.as_str()) {
            return Err(Error::invalid_argument("cyclic continuation ancestry"));
        }
        let record = match shard.get_workflow_execution(req.clone()).await {
            Ok(record) => record,
            Err(error) if missing_child_allowed && is_not_found(&error) => {
                return Ok(Some(Late::Continuation(req.run_id)));
            }
            Err(error) => return Err(error),
        };
        let info = &record.state.execution_info;
        if info.first_execution_run_id != chain {
            return Err(Error::NotPorted("unrelated or reset continuation ancestry"));
        }
        if let Some(ref expected) = child
            && (record.state.execution_state.state() != State::Completed
                || &info.new_execution_run_id != expected)
        {
            return Err(Error::unavailable(
                "incomplete or divergent continuation ancestry",
            ));
        }
        let histories = info
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("missing current version history"))?;
        let branch = version_history::current(histories)?;
        if histories.histories.len() != 1
            || branch.items.len() != 1
            || version_history::last_item(branch)?.version != version
        {
            return Err(Error::NotPorted(
                "competing or cross-version continuation ancestry",
            ));
        }
        let page = shard
            .services()
            .execution_manager
            .read_history_branch(&ReadHistoryBranchRequest {
                shard_id: shard.shard_id(),
                branch_token: branch.branch_token.to_vec(),
                min_event_id: 1,
                max_event_id: 2,
                page_size: 1,
                next_page_token: Vec::new(),
            })
            .await?;
        let first = page
            .history_events
            .first()
            .ok_or_else(|| Error::unavailable("missing current start"))?;
        let start = WorkflowExecutionStartedEventAttributes::of(first)?;
        // A reset inherits its base start. It can prove a direct predecessor
        // but cannot serve as a bridge in a continuation chain.
        if let Some(base) = &info.base_execution_info {
            if child.is_none()
                && base.run_id == key.run_id
                && first.event_id == 1
                && first.version == version
                && start.first_execution_run_id == chain
                && start.original_execution_run_id == key.run_id
            {
                return Ok(Some(Late::Reset));
            }
            return Err(Error::NotPorted("reset in continuation ancestry"));
        }
        if first.event_id != 1
            || first.version != version
            || start.first_execution_run_id != chain
            || start.original_execution_run_id != req.run_id
        {
            return Err(Error::invalid_argument(
                "invalid continuation ancestor start",
            ));
        }
        let previous = &start.continued_execution_run_id;
        if previous == &key.run_id {
            if !valid_child(start) {
                return Err(Error::invalid_argument("invalid continuation child start"));
            }
            return Ok(Some(Late::Continuation(req.run_id)));
        }
        if req.run_id == chain || uuid::Uuid::parse_str(previous).is_err() {
            return Err(Error::NotPorted("unrelated continuation branch"));
        }
        // A validated descendant may attest to a single missing intermediate.
        // If the intermediate exists, always walk and validate it normally.
        missing_child_allowed = record.state.execution_state.state() == State::Completed
            && allow_gap(
                child.is_none(),
                record.state.execution_state.status(),
                info,
                start,
            );
        child = Some(std::mem::replace(&mut req.run_id, previous.clone()));
    }
}

impl WorkflowApi {
    // Direct ReplicateEventsV2 callers own resend. On the stream we are the
    // caller, so refill the exclusive gap, then retry the blocked task once.
    pub async fn apply_stream_history(
        &self,
        source: &str,
        remote: &dyn AdminClient,
        task: HistoryTaskAttributes,
    ) -> Result<()> {
        let err = match self.apply_replication_history(source, task.clone()).await {
            Ok(()) => return Ok(()),
            Err(Error::Service(err)) => err,
            Err(err) => return Err(err),
        };
        let ErrorKind::RetryReplication(gap) = err.kind() else {
            return Err(err.into());
        };
        let mut request = admin::GetWorkflowExecutionRawHistoryV2Request {
            namespace_id: gap.namespace_id.clone(),
            execution: Some(WorkflowExecution {
                workflow_id: gap.workflow_id.clone(),
                run_id: gap.run_id.clone(),
            }),
            start_event_id: gap.start_event_id,
            start_event_version: gap.start_event_version,
            end_event_id: gap.end_event_id,
            end_event_version: gap.end_event_version,
            maximum_page_size: 32,
            next_page_token: Default::default(),
        };
        let mut expected = gap.start_event_id + 1;
        loop {
            let page = remote
                .get_workflow_execution_raw_history_v2(tonic::Request::new(request.clone()))
                .await
                .map_err(|e| Error::unavailable(e.to_string()))?
                .into_inner();
            let branch = page
                .version_history
                .ok_or_else(|| Error::unavailable("missing resend version history"))?;
            if version_history::event_version(&branch, gap.end_event_id)? != gap.end_event_version {
                return Err(Error::NotPorted("resend branch changed"));
            }
            for blob in page.history_batches {
                let events = deserialize_stored_events(&blob.clone().try_into()?)?;
                if events.is_empty() {
                    return Err(Error::unavailable("empty resend batch"));
                }
                for event in &events {
                    if event.event_id != expected
                        || event.version != gap.end_event_version
                        || expected >= gap.end_event_id
                    {
                        return Err(Error::unavailable("resend outside requested history gap"));
                    }
                    expected += 1;
                }
                let base_execution_info = task
                    .base_execution_info
                    .clone()
                    .filter(|b| events[0].event_id > b.lowest_common_ancestor_event_id);
                let refill = HistoryTaskAttributes {
                    namespace_id: gap.namespace_id.clone(),
                    workflow_id: gap.workflow_id.clone(),
                    run_id: gap.run_id.clone(),
                    version_history_items: branch.items.clone(),
                    events: Some(blob),
                    base_execution_info,
                    ..Default::default()
                };
                // A later suffix can arrive before both the fork and the base.
                // Only the first fork node can request one nested prefix. Its
                // exclusive range ends before the fork, so this cannot recurse
                // again on an inherited node.
                if refill
                    .base_execution_info
                    .as_ref()
                    .is_some_and(|b| events[0].event_id == b.lowest_common_ancestor_event_id + 1)
                {
                    Box::pin(self.apply_stream_history(source, remote, refill)).await?;
                } else {
                    self.apply_replication_history(source, refill).await?;
                }
            }
            if page.next_page_token.is_empty() {
                break;
            }
            if request.next_page_token == page.next_page_token {
                return Err(Error::unavailable("stalled resend pagination"));
            }
            request.next_page_token = page.next_page_token;
        }
        if expected != gap.end_event_id {
            return Err(Error::unavailable("incomplete history resend"));
        }
        self.apply_replication_history(source, task).await
    }
}

impl WorkflowApi {
    /// Admin resend uses exclusive endpoints and whole stored history nodes.
    pub async fn get_workflow_execution_raw_history_v2(
        &self,
        input: api::GetWorkflowExecutionRawHistoryV2Request,
    ) -> Result<api::GetWorkflowExecutionRawHistoryV2Response> {
        use prost::Message;
        use temporal_proto::temporal::server::api::token::v1::RawHistoryContinuation;
        let req = input
            .request
            .ok_or_else(|| Error::invalid_argument("missing raw history request"))?;
        let run = req
            .execution
            .ok_or_else(|| Error::invalid_argument("missing raw execution"))?;
        validate_namespace(&input.namespace_id)?;
        let saved = if req.next_page_token.is_empty() {
            None
        } else {
            let token = raw_history::decode_raw_cursor(&req.next_page_token)?;
            if token.version_histories.is_none() {
                return Err(Error::invalid_argument("Invalid version histories."));
            }
            Some(token)
        };
        if req.namespace_id != input.namespace_id
            || req.maximum_page_size <= 0
            || run.workflow_id.is_empty()
            || uuid::Uuid::parse_str(&run.run_id).is_err()
        {
            return Err(Error::invalid_argument("invalid raw history request"));
        }
        let shard = self.shard()?;
        let lookup = WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: input.namespace_id.clone(),
            workflow_id: run.workflow_id.clone(),
            run_id: run.run_id.clone(),
            archetype_id: workflow_archetype_id(),
        };
        let load_histories = async || {
            let record = shard.get_workflow_execution(lookup.clone()).await?;
            record
                .state
                .execution_info
                .version_histories
                .clone()
                .ok_or_else(|| Error::internal("missing raw version history"))
        };
        let loaded;
        let histories = if let Some(histories) = saved
            .as_ref()
            .and_then(|token| token.version_histories.as_ref())
        {
            histories
        } else {
            loaded = load_histories().await?;
            &loaded
        };
        let current = version_history::current(histories)?;
        let first = version_history::first_item(current)?;
        let last = version_history::last_item(current)?;
        let mut start = if req.start_event_id == 0 || req.start_event_version == 0 {
            version_history::item(0, first.version)
        } else {
            version_history::item(req.start_event_id, req.start_event_version)
        };
        let end = if req.end_event_id == 0 || req.end_event_version == 0 {
            version_history::item(last.event_id.saturating_add(1), last.version)
        } else {
            version_history::item(req.end_event_id, req.end_event_version)
        };
        if start.event_id < 0 {
            return Err(Error::invalid_argument(
                "Invalid FirstEventId and NextEventId combination.",
            ));
        }
        let default_end = version_history::item(last.event_id.saturating_add(1), last.version);
        let branch_index = if end == default_end {
            histories.current_version_history_index
        } else {
            version_history::find_first_index_with_item(histories, &end).or_else(|err| {
                if end.event_id <= 1 {
                    return Err(err);
                }
                let previous = version_history::item(end.event_id - 1, end.version);
                version_history::find_first_index_with_item(histories, &previous)
            })?
        };
        let branch = version_history::get(histories, branch_index)?;
        if start != version_history::item(0, first.version)
            && !version_history::contains_item(branch, &start)
        {
            let index = version_history::find_first_index_with_item(histories, &start)?;
            let source = version_history::get(histories, index)?;
            start = version_history::find_lca_item(&branch.items, &source.items)?;
        }
        let mut token = RawHistoryContinuation {
            namespace_id: input.namespace_id,
            workflow_id: run.workflow_id,
            run_id: run.run_id,
            start_event_id: start.event_id,
            start_event_version: start.version,
            end_event_id: end.event_id,
            end_event_version: end.version,
            version_histories: Some(histories.clone()),
            persistence_token: Default::default(),
        };
        if let Some(old) = &saved {
            if old.namespace_id != token.namespace_id
                || old.workflow_id != token.workflow_id
                || old.run_id != token.run_id
                || old.start_event_id != token.start_event_id
                || old.start_event_version != token.start_event_version
                || old.end_event_id != token.end_event_id
                || old.end_event_version != token.end_event_version
            {
                return Err(Error::invalid_argument("Invalid pagination token."));
            }
            token.persistence_token.clone_from(&old.persistence_token);
        }
        if start.event_id >= end.event_id {
            return Err(Error::invalid_argument(
                "invalid raw history range or branch",
            ));
        }
        // Preserve the saved branch selection across current-index changes. Only
        // refresh its metadata, leaving the other histories and bounds intact.
        let snapshot = token.version_histories.as_mut().expect("set above");
        let selected = version_history::get_mut(snapshot, branch_index)?;
        if saved.is_some() && start.event_id + 1 < end.event_id {
            use temporal_dynamicconfig::keys;
            let live = load_histories().await?;
            if !live
                .histories
                .iter()
                .any(|known| known.branch_token == branch.branch_token)
            {
                let known = live
                    .histories
                    .iter()
                    .find(|known| {
                        super::super::history_reverse::is_same_branch(
                            &known.branch_token,
                            &branch.branch_token,
                        )
                    })
                    .ok_or_else(|| {
                        // Go decodes the branch before the storage cursor. Keep
                        // rejecting well-formed identities absent from this run.
                        use temporal_proto::temporal::server::api::persistence::v1::HistoryBranch;
                        if HistoryBranch::decode(&branch.branch_token[..]).is_err() {
                            Error::invalid_argument(concat!(
                                "unable to parse branch token: error deserializing using Proto3 ",
                                "encoding: proto:\u{a0}cannot parse invalid wire-format data"
                            ))
                        } else {
                            Error::invalid_argument("Invalid pagination token.")
                        }
                    })?;
                if keys::ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION
                    .get(&self.dynamic)
                    .get()
                    && keys::ENABLE_PAGINATION_TOKEN_BRANCH_REPLACEMENT
                        .get(&self.dynamic)
                        .get()
                    && !keys::ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION_SHADOW_MODE
                        .get(&self.dynamic)
                        .get()
                {
                    selected.branch_token.clone_from(&known.branch_token);
                }
            }
        }
        let mut response = admin::GetWorkflowExecutionRawHistoryV2Response {
            version_history: Some(selected.clone()),
            ..Default::default()
        };
        if start.event_id + 1 < end.event_id {
            let page = shard
                .services()
                .execution_manager
                .read_raw_history_branch(&ReadHistoryBranchRequest {
                    shard_id: shard.shard_id(),
                    branch_token: selected.branch_token.to_vec(),
                    min_event_id: start.event_id + 1,
                    max_event_id: end.event_id,
                    page_size: req.maximum_page_size,
                    next_page_token: token.persistence_token.to_vec(),
                })
                .await;
            let page = match page {
                Ok(page) => page,
                Err(temporal_persistence::error::PersistenceError::NotFound(_)) => {
                    Default::default()
                }
                Err(error) => return Err(error.into()),
            };
            response.history_batches = page
                .history_event_blobs
                .into_iter()
                .map(Into::into)
                .collect();
            response.history_node_ids = page.node_ids;
            if !page.next_page_token.is_empty() {
                token.persistence_token = page.next_page_token.into();
                response.next_page_token = token.encode_to_vec().into();
            }
        }
        Ok(api::GetWorkflowExecutionRawHistoryV2Response {
            response: Some(response),
        })
    }
}
