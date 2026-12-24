//! Read the current branch from a snapshot of the run, including closed runs.
use super::*;
use prost::Message;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_proto::temporal::api::{
    enums::v1::HistoryEventFilterType, history::v1::History, workflowservice::v1 as frontend,
};
use temporal_proto::temporal::server::api::token::v1::HistoryContinuation;

impl WorkflowApi {
    pub async fn get_workflow_execution_history(
        &self,
        input: api::GetWorkflowExecutionHistoryRequest,
    ) -> Result<api::GetWorkflowExecutionHistoryResponse> {
        let req = input
            .request
            .ok_or_else(|| Error::invalid_argument("Missing history request"))?;
        let close = req.history_event_filter_type() == HistoryEventFilterType::CloseEvent;
        let mut key = key(input.namespace_id, req.execution)?;
        let mut token = HistoryContinuation::decode(&req.next_page_token[..])
            .map_err(|_| Error::invalid_argument("Invalid history token"))?;
        let continuation = !req.next_page_token.is_empty();
        if continuation {
            if token.run_id.is_empty() || (!key.run_id.is_empty() && token.run_id != key.run_id) {
                return Err(Error::invalid_argument("Invalid history run"));
            }
            key.run_id.clone_from(&token.run_id);
        }
        let shard = self.shard()?;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let mut lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::High,
                )
                .await?
                .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                .await?;
            let state = lease.state().expect("loaded");
            key.run_id = state.workflow_key().run_id;
            let branch = state.current_branch_token()?.to_vec();
            let next = state.next_event_id();
            let running = state.is_running();
            let last_batch = state.execution_info().last_first_event_id;
            lease.release()?;
            if continuation
                && (token.branch_token[..] != branch[..]
                    || token.next_event_id > next
                    || token.first_event_id < 1
                    || token.next_event_id < token.first_event_id)
            {
                return Err(Error::invalid_argument("Invalid history continuation"));
            }
            if !continuation {
                token.run_id.clone_from(&key.run_id);
                token.branch_token = branch.clone().into();
                token.first_event_id = 1;
            } else if token.persistence_token.is_empty() {
                token.first_event_id = token.next_event_id;
            }
            if token.persistence_token.is_empty() {
                token.next_event_id = next;
                token.is_workflow_running = running;
            }
            let waiting = running && (close || token.first_event_id == token.next_event_id);
            if waiting && req.wait_new_event && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                continue;
            }
            let mut events = Vec::new();
            if !waiting && token.first_event_id < token.next_event_id {
                let page = shard
                    .services()
                    .execution_manager
                    .read_history_branch(&ReadHistoryBranchRequest {
                        shard_id: shard.shard_id(),
                        branch_token: branch,
                        min_event_id: if close {
                            last_batch
                        } else {
                            token.first_event_id
                        },
                        max_event_id: token.next_event_id,
                        page_size: req.maximum_page_size.clamp(1, 1000),
                        next_page_token: token.persistence_token.to_vec(),
                    })
                    .await?;
                events = page.history_events;
                token.persistence_token = page.next_page_token.into();
                if close {
                    events = events.pop().into_iter().collect();
                }
            }
            let mut response = frontend::GetWorkflowExecutionHistoryResponse::default();
            if !token.persistence_token.is_empty()
                || (req.wait_new_event && token.is_workflow_running)
            {
                response.next_page_token = token.encode_to_vec().into();
            }
            return Ok(api::GetWorkflowExecutionHistoryResponse {
                response: Some(response),
                history: Some(History { events }),
            });
        }
    }
}
