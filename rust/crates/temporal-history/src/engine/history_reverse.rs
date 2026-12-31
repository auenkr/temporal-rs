//! Reads the current branch from its end (`getworkflowexecutionhistoryreverse`).
use super::*;
use prost::Message;
use temporal_dynamicconfig::keys;
use temporal_persistence::manager::history::ReadHistoryBranchReverseRequest;
use temporal_persistence::manager::history_branch::parse_history_branch;
use temporal_proto::temporal::api::{history::v1::History, workflowservice::v1 as frontend};
use temporal_proto::temporal::server::api::token::v1::HistoryContinuation;

pub(super) fn is_same_branch(a: &[u8], b: &[u8]) -> bool {
    match (parse_history_branch(a), parse_history_branch(b)) {
        (Ok(a), Ok(b)) => a.tree_id == b.tree_id && a.branch_id == b.branch_id,
        _ => false,
    }
}

impl WorkflowApi {
    /// `ValidateBranchTokenForExecution`: the branch to read for the token of a page.
    pub(super) fn page_branch(&self, current: Vec<u8>, requested: &[u8]) -> Result<Vec<u8>> {
        if current == requested {
            return Ok(current);
        }
        tracing::warn!("page token does not have the current branch token");
        if keys::ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION_SHADOW_MODE
            .get(&self.dynamic)
            .get()
        {
            return Ok(requested.to_vec());
        }
        if is_same_branch(&current, requested)
            && keys::ENABLE_PAGINATION_TOKEN_BRANCH_REPLACEMENT
                .get(&self.dynamic)
                .get()
        {
            return Ok(current);
        }
        Err(Error::invalid_argument(
            "request branchToken is not current.",
        ))
    }

    pub async fn get_workflow_execution_history_reverse(
        &self,
        input: api::GetWorkflowExecutionHistoryReverseRequest,
    ) -> Result<api::GetWorkflowExecutionHistoryReverseResponse> {
        validate_namespace(&input.namespace_id)?;
        let req = input.request.unwrap_or_default();
        let mut key = key(input.namespace_id, req.execution)?;
        let is_first_page = req.next_page_token.is_empty();
        let mut token = HistoryContinuation::decode(&req.next_page_token[..])
            .map_err(|_| Error::invalid_argument("Invalid NextPageToken."))?;
        let validate_branch = !is_first_page
            && keys::ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION
                .get(&self.dynamic)
                .get();
        if !is_first_page {
            if !key.run_id.is_empty() && key.run_id != token.run_id {
                return Err(Error::invalid_argument(
                    "RunId in the request does not match the NextPageToken.",
                ));
            }
            // Go checks the run mismatch first, then the branch before loading mutable state.
            if validate_branch && token.branch_token.is_empty() {
                return Err(Error::invalid_argument("Invalid NextPageToken."));
            }
            key.run_id.clone_from(&token.run_id);
        }

        let shard = self.shard()?;
        let mut lease = self.located(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        let namespace = state.namespace().name().to_owned();
        let run_id = state.workflow_key().run_id;
        let current = state.current_branch_token()?.to_vec();
        let last_transaction = state.execution_info().last_first_event_txn_id;
        let histories = state.execution_info().version_histories.as_ref();
        let last_item = histories
            .map(|histories| {
                let current = temporal_persistence::version_history::current(histories)?;
                temporal_persistence::version_history::last_item(current)
            })
            .transpose()?;
        lease.release()?;

        let (branch, last_first_transaction_id) = if is_first_page {
            token = HistoryContinuation {
                run_id,
                first_event_id: 1,
                next_event_id: EMPTY_EVENT_ID,
                branch_token: current.clone().into(),
                version_history_item: last_item,
                ..Default::default()
            };
            (current, last_transaction)
        } else if validate_branch {
            let branch = self.page_branch(current, &token.branch_token)?;
            token.branch_token = branch.clone().into();
            // The token of the page has it.
            (branch, 0)
        } else {
            (token.branch_token.to_vec(), 0)
        };
        let mut page = shard
            .services()
            .execution_manager
            .read_full_page_events_reverse(&mut ReadHistoryBranchReverseRequest {
                shard_id: shard.shard_id(),
                branch_token: branch,
                max_event_id: token.next_event_id,
                last_first_transaction_id,
                page_size: req.maximum_page_size.clamp(1, 1000),
                next_page_token: token.persistence_token.to_vec(),
            })
            .await?;
        self.translate_events(&mut page.history_events, &namespace)
            .await?;
        if let Some(event) = page.history_events.last() {
            token.next_event_id = event.event_id - 1;
        }
        token.persistence_token = page.next_page_token.into();
        let next_page_token = if token.next_event_id < token.first_event_id {
            Vec::new()
        } else {
            token.encode_to_vec()
        };
        Ok(api::GetWorkflowExecutionHistoryReverseResponse {
            response: Some(frontend::GetWorkflowExecutionHistoryReverseResponse {
                history: Some(History {
                    events: page.history_events,
                }),
                next_page_token: next_page_token.into(),
            }),
        })
    }
}
