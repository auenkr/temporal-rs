use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use prost::Message;
use serde::{Deserialize, Serialize};
use temporal_persistence::manager::execution::WorkflowMutableState;
use temporal_persistence::manager::history::AppendHistoryNodesRequest;
use temporal_persistence::manager::history_branch::parse_history_branch;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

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

fn decode_state(token: &[u8], key: &WorkflowKey) -> Result<WorkflowMutableState> {
    let token: ImportToken = serde_json::from_slice(token).map_err(|_| invalid_token())?;
    if token.exists || token.version != 1 || token.size != 0 {
        return Err(Error::NotPorted("import into an existing workflow"));
    }
    let bytes = STANDARD.decode(token.row).map_err(|_| invalid_token())?;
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
    if histories.histories.len() != 1
        || branch.tree_id != key.run_id
        || !branch.ancestors.is_empty()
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
        let mut lease = self
            .cache
            .acquire(key.clone(), workflow_archetype_id(), Priority::High)
            .await?;
        match shard
            .get_workflow_execution(WorkflowKeyRequest {
                shard_id: shard.shard_id(),
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                archetype_id: workflow_archetype_id(),
            })
            .await
        {
            Err(error) if is_not_found(&error) => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(Error::NotPorted("import into an existing workflow")),
        }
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
        let mut state = if request.token.is_empty() {
            let first = &batches[0][0];
            if first.event_type() != EventType::WorkflowExecutionStarted {
                return Err(Error::internal(
                    "mutable state is brand new, but events are not imported from beginning",
                ));
            }
            MutableState::new(
                shard.clone(),
                settings,
                namespace.clone(),
                &key.workflow_id,
                &key.run_id,
                crate::time::time_value(first.event_time.as_ref()),
            )
        } else {
            MutableState::from_record(
                shard.clone(),
                settings,
                namespace.clone(),
                decode_state(&request.token, &key)?,
                1,
            )?
        };
        state.provide_namespace(
            crate::error::NamespaceKey::Id(key.namespace_id.clone()),
            Ok(namespace),
        )?;
        if batches.is_empty() {
            let events = updates::loader(shard.as_ref());
            state.refresh_tasks(&events, false).await?;
            lease.install(state)?;
            let write = Write::Create {
                mode: CreateWorkflowMode::BrandNew,
                previous_run_id: String::new(),
                previous_last_write_version: 0,
                check_run_already_exists: true,
            };
            lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Passive,
                    None,
                    WriteEffects::default(),
                )
                .await?
                .release()?;
            return Ok(Default::default());
        }
        let history = request.version_history.ok_or_else(invalid_token)?;
        let mut next = state.next_event_id();
        let version = batches[0][0].version;
        for event in batches.iter().flatten() {
            if event.event_id != next || next == i64::MAX {
                return Err(Error::invalid_argument("event ID mismatch"));
            }
            if event.version != version
                || version_history::event_version(&history, next)? != version
            {
                return Err(Error::invalid_argument("event version mismatch"));
            }
            next += 1;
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
        let mut row = describe::record_to_proto(state.to_record());
        row.chasm_nodes.clear();
        let token = ImportToken {
            exists: false,
            version: 1,
            size: 0,
            row: STANDARD.encode(row.encode_to_vec()),
        };
        let token = serde_json::to_vec(&token).map_err(|err| Error::internal(err.to_string()))?;
        Ok(api::ImportWorkflowExecutionResponse {
            token: token.into(),
            events_applied: true,
        })
    }
}
