use super::*;
use prost::Message;
use temporal_persistence::error::PersistenceError;
use temporal_proto::temporal::server::api::{
    adminservice::v1 as admin, history::v1::VersionHistories, token::v1::RawHistoryContinuation,
};

pub(super) fn decode_raw_cursor(bytes: &[u8]) -> Result<RawHistoryContinuation> {
    RawHistoryContinuation::decode(bytes).map_err(|_| {
        ServiceError::unknown("proto:\u{a0}cannot parse invalid wire-format data").into()
    })
}

fn select_branch<'a>(
    request: &mut admin::GetWorkflowExecutionRawHistoryRequest,
    histories: &'a VersionHistories,
) -> Result<&'a VersionHistory> {
    let current = version_history::current(histories)?;
    let first = version_history::first_item(current)?;
    let last = version_history::last_item(current)?;
    if request.start_event_id == 0 || request.start_event_version == 0 {
        request.start_event_id = 1;
        request.start_event_version = first.version;
    }
    if request.end_event_id == 0 || request.end_event_version == 0 {
        request.end_event_id = last.event_id;
        request.end_event_version = last.version;
    }
    if request.start_event_id < 0 {
        return Err(Error::invalid_argument(
            "Invalid FirstEventId and NextEventId combination.",
        ));
    }
    let end = version_history::item(request.end_event_id, request.end_event_version);
    let target = if end == last {
        current
    } else {
        let index = version_history::find_first_index_with_item(histories, &end)?;
        version_history::get(histories, index)?
    };
    let start = version_history::item(request.start_event_id, request.start_event_version);
    if start != version_history::item(1, first.version)
        && !version_history::contains_item(target, &start)
    {
        let index = version_history::find_first_index_with_item(histories, &start)?;
        let source = version_history::get(histories, index)?;
        let ancestor = version_history::find_lca_item(&target.items, &source.items)?;
        request.start_event_id = ancestor.event_id;
        request.start_event_version = ancestor.version;
    }
    Ok(target)
}

impl WorkflowApi {
    pub async fn get_workflow_execution_raw_history(
        &self,
        input: api::GetWorkflowExecutionRawHistoryRequest,
    ) -> Result<api::GetWorkflowExecutionRawHistoryResponse> {
        let mut request = input.request.unwrap_or_default();
        let run = request.execution.take().unwrap_or_default();
        if run.workflow_id.is_empty() {
            return Err(Error::invalid_argument("WorkflowId is not set on request."));
        }
        if uuid::Uuid::parse_str(&run.run_id).is_err() {
            return Err(Error::invalid_argument("Invalid RunId."));
        }
        if request.maximum_page_size <= 0 {
            return Err(Error::invalid_argument("Invalid PageSize."));
        }
        if request.start_event_id == 0
            && request.start_event_version == 0
            && request.end_event_id == 0
            && request.end_event_version == 0
        {
            return Err(Error::invalid_argument("Invalid event query range."));
        }
        let shard = self.shard()?;
        shard
            .services()
            .namespaces
            .by_id(&input.namespace_id)
            .await?;
        let mut token = if request.next_page_token.is_empty() {
            let record = shard
                .get_workflow_execution(WorkflowKeyRequest {
                    shard_id: shard.shard_id(),
                    namespace_id: input.namespace_id,
                    workflow_id: run.workflow_id.clone(),
                    run_id: run.run_id.clone(),
                    archetype_id: workflow_archetype_id(),
                })
                .await?;
            RawHistoryContinuation {
                version_histories: record.state.execution_info.version_histories.clone(),
                ..Default::default()
            }
        } else {
            decode_raw_cursor(&request.next_page_token)?
        };
        let histories = token
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("Invalid version histories."))?;
        let branch = select_branch(&mut request, histories)?;
        if request.next_page_token.is_empty() {
            token.namespace_id = request.namespace_id;
            token.workflow_id = run.workflow_id;
            token.run_id = run.run_id;
            token.start_event_id = request.start_event_id;
            token.start_event_version = request.start_event_version;
            token.end_event_id = request.end_event_id;
            token.end_event_version = request.end_event_version;
        } else if token.namespace_id != request.namespace_id
            || token.workflow_id != run.workflow_id
            || token.run_id != run.run_id
            || token.start_event_id != request.start_event_id
            || token.start_event_version != request.start_event_version
            || token.end_event_id != request.end_event_id
            || token.end_event_version != request.end_event_version
        {
            return Err(Error::invalid_argument("Invalid pagination token."));
        }
        let page = shard
            .services()
            .execution_manager
            .read_raw_history_branch(&ReadHistoryBranchRequest {
                shard_id: shard.shard_id(),
                branch_token: branch.branch_token.to_vec(),
                min_event_id: token.start_event_id,
                max_event_id: token.end_event_id.wrapping_add(1),
                page_size: request.maximum_page_size,
                next_page_token: token.persistence_token.to_vec(),
            })
            .await;
        let page = match page {
            Ok(page) => page,
            Err(PersistenceError::NotFound(_)) => Default::default(),
            Err(error) => return Err(error.into()),
        };
        let mut response = admin::GetWorkflowExecutionRawHistoryResponse {
            version_history: Some(branch.clone()),
            history_node_ids: page.node_ids,
            history_batches: page
                .history_event_blobs
                .into_iter()
                .map(Into::into)
                .collect(),
            ..Default::default()
        };
        if !page.next_page_token.is_empty() {
            token.persistence_token = page.next_page_token.into();
            response.next_page_token = token.encode_to_vec().into();
        }
        Ok(api::GetWorkflowExecutionRawHistoryResponse {
            response: Some(response),
        })
    }
}

#[test]
fn raw_history_v1_branch_bounds() {
    use version_history::{item, new_histories, new_history};

    let mut histories = new_histories(new_history(vec![1], vec![item(3, 7), item(9, 10)]));
    histories
        .histories
        .push(new_history(vec![2], vec![item(3, 7), item(8, 12)]));
    let mut request = admin::GetWorkflowExecutionRawHistoryRequest {
        start_event_id: 5,
        start_event_version: 10,
        end_event_id: 8,
        end_event_version: 12,
        ..Default::default()
    };
    let target = select_branch(&mut request, &histories).unwrap();
    assert_eq!(target, &histories.histories[1]);
    assert_eq!(
        (request.start_event_id, request.start_event_version),
        (3, 7)
    );
    request.start_event_version = 0;
    request.end_event_id = 0;
    let target = select_branch(&mut request, &histories).unwrap();
    assert_eq!(target, &histories.histories[0]);
    assert_eq!(
        (request.start_event_id, request.start_event_version),
        (1, 7)
    );
    assert_eq!((request.end_event_id, request.end_event_version), (9, 10));
}
