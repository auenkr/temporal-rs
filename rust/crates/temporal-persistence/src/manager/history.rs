//! History branches (`history_manager.go`, `history_manager_util.go` and `history_node_util.go`).
//!
//! A branch is a list of ranges: nodes of its ancestors, then its own. Several nodes can have the
//! same node ID. The one with the highest transaction ID that is linked to its predecessor is
//! valid; others are left behind by failed writes.

use std::collections::{BTreeMap, HashMap};

use temporal_proto::temporal::api::history::v1::{History, HistoryEvent};
use temporal_proto::temporal::server::api::history::v1::StrippedHistoryEvent;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use super::history_branch::{self, begin_node_id, parse_history_branch, sort_ancestors};
use super::{Call, ExecutionManager};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::serialization::{FIRST_EVENT_ID, Stored, decode, deserialize_events, serialize_events};
use crate::token::{self, HistoryPagingToken};
use crate::types::{self, DeleteHistoryBranchRange, HistoryNode, PageRequest};

const EMPTY_EVENT_ID: i64 = 0;
/// Also Go's `common.EndEventID`.
const LAST_EVENT_ID: i64 = i64::MAX;
const NOT_STARTED: i64 = -1;
const DEFAULT_LAST_NODE_ID: i64 = FIRST_EVENT_ID - 1;
const DEFAULT_LAST_TRANSACTION_ID: i64 = 0;
/// Trimming reads only metadata, which is cheap.
const TRIM_PAGE_SIZE: i32 = 1000;

const EMPTY_EVENTS: &str = "corrupted history event batch, empty events";
const WRONG_VERSION: &str = "corrupted history event batch, wrong version and IDs";
const NOT_CONTIGUOUS: &str = "corrupted history event batch, eventID is not contiguous";

#[derive(Clone, Debug)]
pub struct AppendHistoryNodesRequest {
    pub shard_id: i32,
    /// Whether this is the first write to the branch.
    pub is_new_branch: bool,
    /// See [`history_branch::build_garbage_cleanup_info`].
    pub info: String,
    pub branch_token: Vec<u8>,
    /// The ID of the first event becomes the node ID.
    pub events: Vec<Stored<HistoryEvent>>,
    pub prev_transaction_id: i64,
    pub transaction_id: i64,
}

#[derive(Clone, Debug)]
pub struct AppendRawHistoryNodesRequest {
    pub shard_id: i32,
    pub is_new_branch: bool,
    pub info: String,
    pub branch_token: Vec<u8>,
    /// A serialized `History`.
    pub history: DataBlob,
    pub prev_transaction_id: i64,
    pub transaction_id: i64,
    /// The ID of the first event.
    pub node_id: i64,
}

#[derive(Clone, Debug)]
pub struct ReadHistoryBranchRequest {
    pub shard_id: i32,
    pub branch_token: Vec<u8>,
    /// Inclusive.
    pub min_event_id: i64,
    /// Exclusive.
    pub max_event_id: i64,
    /// The maximum number of batches. A page can have fewer, even none, before the last one.
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
}

/// The events are for reading only: unknown fields are dropped. Copy history with
/// [`ExecutionManager::read_raw_history_branch`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadHistoryBranchResponse {
    pub history_events: Vec<HistoryEvent>,
    pub next_page_token: Vec<u8>,
    /// Bytes read from the store.
    pub size: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadHistoryBranchByBatchResponse {
    pub history: Vec<History>,
    pub transaction_ids: Vec<i64>,
    pub next_page_token: Vec<u8>,
    pub size: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadRawHistoryBranchResponse {
    pub history_event_blobs: Vec<DataBlob>,
    pub node_ids: Vec<i64>,
    pub next_page_token: Vec<u8>,
    pub size: usize,
}

#[derive(Clone, Debug)]
pub struct ReadHistoryBranchReverseRequest {
    pub shard_id: i32,
    pub branch_token: Vec<u8>,
    /// Inclusive. 0 starts at the end.
    pub max_event_id: i64,
    /// The transaction ID of the last valid node.
    pub last_first_transaction_id: i64,
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct ForkHistoryBranchRequest {
    pub shard_id: i32,
    pub fork_branch_token: Vec<u8>,
    /// The first node of the new branch. It must be the ID of the first event of a batch, and
    /// higher than 1.
    pub fork_node_id: i64,
    pub info: String,
}

#[derive(Clone, Debug)]
pub struct DeleteHistoryBranchRequest {
    pub shard_id: i32,
    pub branch_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct TrimHistoryBranchRequest {
    pub shard_id: i32,
    pub branch_token: Vec<u8>,
    /// The last valid node.
    pub node_id: i64,
    pub transaction_id: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryBranchDetail {
    pub branch_info: Option<pb::HistoryBranch>,
    pub fork_time: Option<prost_types::Timestamp>,
    pub info: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetAllHistoryTreeBranchesResponse {
    pub branches: Vec<HistoryBranchDetail>,
    pub next_page_token: Vec<u8>,
}

/// Valid nodes of one page, and the position after them.
struct NodePage {
    nodes: Vec<HistoryNode>,
    token: HistoryPagingToken,
}

impl NodePage {
    fn size(&self) -> usize {
        self.nodes.iter().map(|n| n.events.data.len()).sum()
    }
}

struct ReadRange<'a> {
    shard_id: i32,
    branch_token: &'a [u8],
    ranges: &'a [pb::HistoryBranchRange],
    min_node_id: i64,
    max_node_id: i64,
    page_size: i32,
    metadata_only: bool,
    reverse: bool,
}

fn invalid(msg: &str) -> PersistenceError {
    PersistenceError::InvalidPersistenceRequest(msg.into())
}

fn data_loss(msg: impl Into<String>) -> PersistenceError {
    let msg = msg.into();
    tracing::error!("{msg}");
    PersistenceError::DataLoss(msg)
}

impl ExecutionManager {
    /// Appends a batch of events and returns its size.
    pub async fn append_history_nodes(&self, request: &AppendHistoryNodesRequest) -> Result<usize> {
        let node = self.serialize_append(request)?;
        self.append("AppendHistoryNodes", &node).await
    }

    /// Appends a serialized batch of events and returns its size.
    pub async fn append_raw_history_nodes(
        &self,
        request: AppendRawHistoryNodesRequest,
    ) -> Result<usize> {
        let node = self.serialize_append_raw(request)?;
        self.append("AppendRawHistoryNodes", &node).await
    }

    async fn append(
        &self,
        operation: &'static str,
        request: &types::AppendHistoryNodesRequest,
    ) -> Result<usize> {
        self.calls
            .run(Call::new(operation).shard(request.shard_id), || {
                self.store.append_history_nodes(request)
            })
            .await?;
        Ok(request.node.events.data.len())
    }

    pub(super) fn serialize_append(
        &self,
        request: &AppendHistoryNodesRequest,
    ) -> Result<types::AppendHistoryNodesRequest> {
        let Some(first) = request.events.first() else {
            return Err(invalid("events to be appended cannot be empty"));
        };
        if first.event_id <= 0 {
            return Err(invalid("eventID cannot be less than 1"));
        }
        for (event, id) in request.events.iter().zip(first.event_id..) {
            if event.version != first.version {
                return Err(invalid("event version must be the same inside a batch"));
            }
            if event.event_id != id {
                return Err(invalid("event ID must be continous"));
            }
        }
        self.serialize_append_raw(AppendRawHistoryNodesRequest {
            shard_id: request.shard_id,
            is_new_branch: request.is_new_branch,
            info: request.info.clone(),
            branch_token: request.branch_token.clone(),
            history: serialize_events(&request.events)?,
            prev_transaction_id: request.prev_transaction_id,
            transaction_id: request.transaction_id,
            node_id: first.event_id,
        })
    }

    fn serialize_append_raw(
        &self,
        request: AppendRawHistoryNodesRequest,
    ) -> Result<types::AppendHistoryNodesRequest> {
        let mut branch = parse_history_branch(&request.branch_token)?;
        if request.history.data.is_empty() {
            return Err(invalid("events to be appended cannot be empty"));
        }
        sort_ancestors(&mut branch.ancestors);
        if request.node_id <= 0 {
            return Err(invalid("eventID cannot be less than 1"));
        }
        let size = request.history.data.len();
        let limit = (self.options.transaction_size_limit)();
        if size > limit {
            return Err(PersistenceError::TransactionSizeLimit(format!(
                "transaction size of {size} bytes exceeds limit of {limit} bytes"
            )));
        }
        if request.node_id < begin_node_id(&branch) {
            return Err(invalid("cannot append to ancestors' nodes"));
        }
        let tree_info = request
            .is_new_branch
            .then(|| history_branch::tree_info(&request.branch_token, &branch, &request.info))
            .transpose()?;
        Ok(types::AppendHistoryNodesRequest {
            branch_token: request.branch_token,
            is_new_branch: request.is_new_branch,
            info: request.info,
            branch_info: history_branch::to_wire(&branch),
            tree_info,
            node: HistoryNode {
                node_id: request.node_id,
                transaction_id: request.transaction_id,
                prev_transaction_id: request.prev_transaction_id,
                events: request.history,
            },
            shard_id: request.shard_id,
        })
    }

    /// Creates a branch that shares the nodes before the fork node, and returns its token.
    pub async fn fork_history_branch(&self, request: &ForkHistoryBranchRequest) -> Result<Vec<u8>> {
        if request.fork_node_id <= 1 {
            return Err(invalid("ForkNodeID must be > 1"));
        }
        let fork_branch = parse_history_branch(&request.fork_branch_token)?;
        let mut new_branch = fork_branch.clone();
        new_branch.branch_id = uuid::Uuid::new_v4().to_string();
        new_branch.ancestors = fork_ancestors(&fork_branch, request.fork_node_id);
        let new_branch_token = new_branch.to_blob()?.data;
        let store_request = types::ForkHistoryBranchRequest {
            new_branch_token: new_branch_token.clone(),
            fork_branch_info: history_branch::to_wire(&fork_branch),
            tree_info: history_branch::tree_info(&new_branch_token, &new_branch, &request.info)?,
            fork_node_id: request.fork_node_id,
            new_branch_id: new_branch.branch_id.clone(),
            info: request.info.clone(),
            shard_id: request.shard_id,
        };
        let call = Call::new("ForkHistoryBranch").shard(request.shard_id);
        self.calls
            .run(call, || self.store.fork_history_branch(&store_request))
            .await?;
        Ok(new_branch_token)
    }

    /// Deletes a branch with the nodes of its ancestors that no other branch uses.
    pub async fn delete_history_branch(&self, request: &DeleteHistoryBranchRequest) -> Result<()> {
        let branch = parse_history_branch(&request.branch_token)?;
        let call = Call::new("DeleteHistoryBranch").shard(request.shard_id);
        self.calls
            .run(call, || async {
                let others = self
                    .store
                    .get_history_tree_containing_branch(request.shard_id, &request.branch_token)
                    .await?
                    .iter()
                    .map(|blob| {
                        let info: pb::HistoryTreeInfo = decode(blob)?;
                        info.branch_info.ok_or_else(|| {
                            PersistenceError::Internal("history tree info has no branch".into())
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.store
                    .delete_history_branch(&types::DeleteHistoryBranchRequest {
                        branch_token: request.branch_token.clone(),
                        branch_info: history_branch::to_wire(&branch),
                        shard_id: request.shard_id,
                        branch_ranges: ranges_to_delete(&branch, &others),
                    })
                    .await
            })
            .await
    }

    /// Deletes nodes left behind by failed writes, up to the last valid node.
    pub async fn trim_history_branch(&self, request: &TrimHistoryBranchRequest) -> Result<()> {
        let call = Call::new("TrimHistoryBranch").shard(request.shard_id);
        self.calls.run(call, || self.trim(request)).await
    }

    pub(super) async fn trim(&self, request: &TrimHistoryBranchRequest) -> Result<()> {
        let branch = parse_history_branch(&request.branch_token)?;
        let max_node_id = request.node_id + 1;
        let ranges = history_branch::ranges(&branch, max_node_id);
        let read = ReadRange {
            shard_id: request.shard_id,
            branch_token: &request.branch_token,
            ranges: &ranges,
            min_node_id: FIRST_EVENT_ID,
            max_node_id,
            page_size: TRIM_PAGE_SIZE,
            metadata_only: true,
            reverse: false,
        };
        let mut by_transaction = HashMap::new();
        let mut next = Some(first_page(FIRST_EVENT_ID - 1, DEFAULT_LAST_TRANSACTION_ID));
        while let Some(mut token) = next {
            let nodes = self.read_nodes(&read, &mut token).await?;
            let range = token.current_range_index as usize;
            for node in nodes {
                by_transaction.insert(
                    node.transaction_id,
                    NodeMetadata {
                        range,
                        node_id: node.node_id,
                        transaction_id: node.transaction_id,
                        prev_transaction_id: node.prev_transaction_id,
                    },
                );
            }
            next = advance(token, false);
        }

        let nodes = match nodes_to_trim(request.node_id, request.transaction_id, &by_transaction) {
            Ok(nodes) => nodes,
            Err(error) => {
                tracing::debug!(
                    %error,
                    "unable to trim history branch due to existing history node not fully onboarded"
                );
                return Ok(());
            }
        };
        for node in nodes {
            let owner = pb::HistoryBranch {
                tree_id: branch.tree_id.clone(),
                branch_id: ranges[node.range].branch_id.clone(),
                ancestors: ranges[..node.range].to_vec(),
            };
            self.store
                .delete_history_nodes(&types::DeleteHistoryNodesRequest {
                    branch_token: request.branch_token.clone(),
                    shard_id: request.shard_id,
                    branch_info: history_branch::to_wire(&owner),
                    node_id: node.node_id,
                    transaction_id: node.transaction_id,
                })
                .await?;
        }
        Ok(())
    }

    pub async fn read_history_branch(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        let call = Call::new("ReadHistoryBranch").shard(request.shard_id);
        let batches = self.calls.run(call, || self.read_batches(request)).await?;
        Ok(ReadHistoryBranchResponse {
            history_events: batches.history.into_iter().flat_map(|h| h.events).collect(),
            next_page_token: batches.next_page_token,
            size: batches.size,
        })
    }

    pub async fn read_history_branch_by_batch(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchByBatchResponse> {
        let call = Call::new("ReadHistoryBranchByBatch").shard(request.shard_id);
        self.calls.run(call, || self.read_batches(request)).await
    }

    pub async fn read_raw_history_branch(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadRawHistoryBranchResponse> {
        let call = Call::new("ReadRawHistoryBranch").shard(request.shard_id);
        self.calls
            .run(call, || async {
                let page = self.read_page(request).await?;
                Ok(ReadRawHistoryBranchResponse {
                    size: page.size(),
                    node_ids: page.nodes.iter().map(|n| n.node_id).collect(),
                    history_event_blobs: page.nodes.into_iter().map(|n| n.events).collect(),
                    next_page_token: next_page_token(page.token, false)?,
                })
            })
            .await
    }

    /// Reads from the end. The events are in descending order.
    pub async fn read_history_branch_reverse(
        &self,
        request: &ReadHistoryBranchReverseRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        let call = Call::new("ReadHistoryBranchReverse").shard(request.shard_id);
        self.calls
            .run(call, || async {
                let mut page = self.read_page_reverse(request).await?;
                let size = page.size();
                let mut history_events = Vec::new();
                for node in &page.nodes {
                    let events = deserialize_events(&node.events)?;
                    let (first, last) = check_batch(&events)?;
                    let previous = page.token.last_event_id;
                    if previous != EMPTY_EVENT_ID && last != previous - 1 {
                        return Err(batch_loss(NOT_CONTIGUOUS));
                    }
                    page.token.last_event_id = first;
                    history_events.extend(events.into_iter().rev());
                }
                Ok(ReadHistoryBranchResponse {
                    history_events,
                    next_page_token: next_page_token(page.token, true)?,
                    size,
                })
            })
            .await
    }

    pub async fn get_all_history_tree_branches(
        &self,
        request: &PageRequest,
    ) -> Result<GetAllHistoryTreeBranchesResponse> {
        let response = self
            .calls
            .run(Call::new("GetAllHistoryTreeBranches"), || {
                self.store.get_all_history_tree_branches(request)
            })
            .await?;
        let branches = response.branches.into_iter().map(|branch| {
            let info: pb::HistoryTreeInfo =
                decode(&DataBlob::from_row(branch.data, &branch.encoding))?;
            Ok(HistoryBranchDetail {
                branch_info: info.branch_info,
                fork_time: info.fork_time,
                info: info.info,
            })
        });
        Ok(GetAllHistoryTreeBranchesResponse {
            branches: branches.collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    /// Reads pages until there are at least `page_size` events. Advances the token of the request.
    pub async fn read_full_page_events(
        &self,
        request: &mut ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        let mut result = ReadHistoryBranchResponse::default();
        loop {
            let page = self.read_history_branch(request).await?;
            result.history_events.extend(page.history_events);
            result.size += page.size;
            result.next_page_token = page.next_page_token;
            if is_full(result.history_events.len(), request.page_size)
                || result.next_page_token.is_empty()
            {
                return Ok(result);
            }
            request.next_page_token = result.next_page_token.clone();
        }
    }

    /// Like [`Self::read_full_page_events`], counting batches.
    pub async fn read_full_page_raw_events(
        &self,
        request: &mut ReadHistoryBranchRequest,
    ) -> Result<ReadRawHistoryBranchResponse> {
        let mut result = ReadRawHistoryBranchResponse::default();
        loop {
            let page = self.read_raw_history_branch(request).await?;
            result.history_event_blobs.extend(page.history_event_blobs);
            result.node_ids.extend(page.node_ids);
            result.size += page.size;
            result.next_page_token = page.next_page_token;
            if is_full(result.history_event_blobs.len(), request.page_size)
                || result.next_page_token.is_empty()
            {
                return Ok(result);
            }
            request.next_page_token = result.next_page_token.clone();
        }
    }

    /// Like [`Self::read_full_page_events`], keeping the batches apart.
    pub async fn read_full_page_events_by_batch(
        &self,
        request: &mut ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchByBatchResponse> {
        let mut result = ReadHistoryBranchByBatchResponse::default();
        let mut events = 0;
        loop {
            let page = self.read_history_branch_by_batch(request).await?;
            events += page.history.iter().map(|h| h.events.len()).sum::<usize>();
            result.history.extend(page.history);
            result.transaction_ids.extend(page.transaction_ids);
            result.size += page.size;
            result.next_page_token = page.next_page_token;
            if is_full(events, request.page_size) || result.next_page_token.is_empty() {
                return Ok(result);
            }
            request.next_page_token = result.next_page_token.clone();
        }
    }

    /// Like [`Self::read_full_page_events`], from the end.
    pub async fn read_full_page_events_reverse(
        &self,
        request: &mut ReadHistoryBranchReverseRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        let mut result = ReadHistoryBranchResponse::default();
        loop {
            let page = self.read_history_branch_reverse(request).await?;
            result.history_events.extend(page.history_events);
            result.size += page.size;
            result.next_page_token = page.next_page_token;
            if is_full(result.history_events.len(), request.page_size)
                || result.next_page_token.is_empty()
            {
                return Ok(result);
            }
            request.next_page_token = result.next_page_token.clone();
        }
    }

    async fn read_batches(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchByBatchResponse> {
        let mut page = self.read_page(request).await?;
        let mut response = ReadHistoryBranchByBatchResponse {
            size: page.size(),
            ..Default::default()
        };
        for node in &page.nodes {
            let events = deserialize_events(&node.events)?;
            let (first, last) = check_batch(&events)?;
            if first != page.token.last_event_id + 1 {
                return Err(batch_loss(NOT_CONTIGUOUS));
            }
            page.token.last_event_id = last;
            response.transaction_ids.push(node.transaction_id);
            response.history.push(History { events });
        }
        response.next_page_token = next_page_token(page.token, false)?;
        Ok(response)
    }

    async fn read_page(&self, request: &ReadHistoryBranchRequest) -> Result<NodePage> {
        let branch = parse_history_branch(&request.branch_token)?;
        let mut token = parse_token(
            &request.next_page_token,
            request.min_event_id - 1,
            DEFAULT_LAST_TRANSACTION_ID,
        )?;
        let read = ReadRange {
            shard_id: request.shard_id,
            branch_token: &request.branch_token,
            ranges: &history_branch::ranges(&branch, request.max_event_id),
            min_node_id: request.min_event_id,
            max_node_id: request.max_event_id,
            page_size: request.page_size,
            metadata_only: false,
            reverse: false,
        };
        let nodes = self.read_nodes(&read, &mut token).await?;
        check_found(&nodes, &request.next_page_token)?;
        let nodes = valid_nodes(token.last_node_id, token.last_transaction_id, nodes)?;
        if let Some(last) = nodes.last() {
            token.last_node_id = last.node_id;
            token.last_transaction_id = last.transaction_id;
        }
        Ok(NodePage { nodes, token })
    }

    async fn read_page_reverse(
        &self,
        request: &ReadHistoryBranchReverseRequest,
    ) -> Result<NodePage> {
        let branch = parse_history_branch(&request.branch_token)?;
        let max_node_id = if request.max_event_id == EMPTY_EVENT_ID {
            LAST_EVENT_ID
        } else {
            request.max_event_id.saturating_add(1)
        };
        let mut token = parse_token(
            &request.next_page_token,
            request.max_event_id,
            request.last_first_transaction_id,
        )?;
        let read = ReadRange {
            shard_id: request.shard_id,
            branch_token: &request.branch_token,
            ranges: &history_branch::ranges(&branch, max_node_id),
            min_node_id: FIRST_EVENT_ID,
            max_node_id,
            page_size: request.page_size,
            metadata_only: false,
            reverse: true,
        };
        let nodes = self.read_nodes(&read, &mut token).await?;
        check_found(&nodes, &request.next_page_token)?;
        let nodes = valid_nodes_reverse(token.last_node_id, token.last_transaction_id, nodes)?;
        if let Some(last) = nodes.last() {
            token.last_node_id = last.node_id;
            token.last_transaction_id = last.prev_transaction_id;
        }
        Ok(NodePage { nodes, token })
    }

    /// Reads one page of the range that the token points to.
    async fn read_nodes(
        &self,
        read: &ReadRange<'_>,
        token: &mut HistoryPagingToken,
    ) -> Result<Vec<HistoryNode>> {
        if token.current_range_index == NOT_STARTED {
            let mut relevant = (0..).zip(read.ranges).filter(|(_, range)| {
                read.min_node_id < range.end_node_id && range.begin_node_id < read.max_node_id
            });
            let first = relevant.next().map(|(i, _)| i);
            let last = relevant.last().map(|(i, _)| i).or(first);
            let (Some(first), Some(last)) = (first, last) else {
                return Err(data_loss("branchRange is corrupted"));
            };
            (token.current_range_index, token.final_range_index) = if read.reverse {
                (last, first)
            } else {
                (first, last)
            };
        }
        let range = usize::try_from(token.current_range_index)
            .ok()
            .and_then(|i| read.ranges.get(i))
            .ok_or_else(|| {
                PersistenceError::InvalidArgument("invalid range in history page token".into())
            })?;
        let response = self
            .store
            .read_history_branch(&types::ReadHistoryBranchRequest {
                branch_token: read.branch_token.to_vec(),
                branch_id: range.branch_id.clone(),
                min_node_id: read.min_node_id,
                // The branch can have more nodes than the part used here.
                max_node_id: read.max_node_id.min(range.end_node_id),
                page_size: read.page_size,
                next_page_token: std::mem::take(&mut token.store_token),
                shard_id: read.shard_id,
                metadata_only: read.metadata_only,
                reverse_order: read.reverse,
            })
            .await?;
        token.store_token = response.next_page_token;
        Ok(response.nodes)
    }
}

fn is_full(count: usize, page_size: i32) -> bool {
    count as i64 >= i64::from(page_size)
}

fn first_page(last_event_id: i64, last_transaction_id: i64) -> HistoryPagingToken {
    HistoryPagingToken {
        last_event_id,
        current_range_index: NOT_STARTED,
        last_node_id: DEFAULT_LAST_NODE_ID,
        last_transaction_id,
        ..Default::default()
    }
}

fn parse_token(
    token: &[u8],
    last_event_id: i64,
    last_transaction_id: i64,
) -> Result<HistoryPagingToken> {
    if token.is_empty() {
        return Ok(first_page(last_event_id, last_transaction_id));
    }
    token::decode_json(token)
}

/// The position of the next page, or `None` after the last one.
fn advance(mut token: HistoryPagingToken, reverse: bool) -> Option<HistoryPagingToken> {
    if token.store_token.is_empty() {
        if token.current_range_index == token.final_range_index {
            return None;
        }
        token.current_range_index += if reverse { -1 } else { 1 };
    }
    Some(token)
}

fn next_page_token(token: HistoryPagingToken, reverse: bool) -> Result<Vec<u8>> {
    advance(token, reverse).map_or_else(|| Ok(Vec::new()), |token| token::encode_json(&token))
}

fn check_found(nodes: &[HistoryNode], page_token: &[u8]) -> Result<()> {
    if nodes.is_empty() && page_token.is_empty() {
        return Err(PersistenceError::NotFound(
            "Workflow execution history not found.".into(),
        ));
    }
    Ok(())
}

/// Skips nodes with a lower transaction ID than their predecessor. Of nodes with the same ID the
/// store returns the one with the highest transaction ID first.
fn valid_nodes(
    mut last_node_id: i64,
    mut last_transaction_id: i64,
    nodes: Vec<HistoryNode>,
) -> Result<Vec<HistoryNode>> {
    let mut valid = Vec::with_capacity(nodes.len());
    for node in nodes {
        if node.transaction_id < last_transaction_id {
            continue;
        }
        if node.node_id < last_node_id {
            return Err(data_loss("corrupted data, nodeID cannot decrease"));
        }
        if node.node_id == last_node_id {
            return Err(data_loss(
                "corrupted data, same nodeID must have smaller txnID",
            ));
        }
        last_transaction_id = node.transaction_id;
        last_node_id = node.node_id;
        valid.push(node);
    }
    Ok(valid)
}

/// Follows the links to previous transactions.
fn valid_nodes_reverse(
    mut last_node_id: i64,
    mut last_transaction_id: i64,
    nodes: Vec<HistoryNode>,
) -> Result<Vec<HistoryNode>> {
    let mut valid = Vec::with_capacity(nodes.len());
    for node in nodes {
        if last_node_id == DEFAULT_LAST_NODE_ID {
            last_node_id = node.node_id;
        }
        if last_transaction_id == 0 {
            tracing::warn!("lastTransactionID is not set, this should not happen");
        } else if node.transaction_id != last_transaction_id {
            continue;
        }
        if node.node_id > last_node_id {
            return Err(data_loss("corrupted data, nodeID cannot decrease"));
        }
        last_transaction_id = node.prev_transaction_id;
        last_node_id = node.node_id;
        valid.push(node);
    }
    Ok(valid)
}

fn batch_loss(cause: &str) -> PersistenceError {
    data_loss(format!("Potential data loss: {cause}"))
}

fn check_ids(ends: Option<((i64, i64), (i64, i64))>, count: usize) -> Result<(i64, i64)> {
    let Some(((first, first_version), (last, last_version))) = ends else {
        return Err(batch_loss(EMPTY_EVENTS));
    };
    if first_version != last_version || first + count as i64 - 1 != last {
        return Err(batch_loss(WRONG_VERSION));
    }
    Ok((first, last))
}

/// Returns the first and the last event ID. Events of a batch have the same version and
/// consecutive IDs.
fn check_batch(events: &[HistoryEvent]) -> Result<(i64, i64)> {
    let ends = events.first().zip(events.last());
    let ends = ends.map(|(a, b)| ((a.event_id, a.version), (b.event_id, b.version)));
    check_ids(ends, events.len())
}

/// Checks a batch that was read raw. `last_event_id` is the last event of the previous batch, or 0
/// if it is not known.
pub fn validate_batch(batch: &[StrippedHistoryEvent], last_event_id: i64) -> Result<()> {
    let ends = batch.first().zip(batch.last());
    let ends = ends.map(|(a, b)| ((a.event_id, a.version), (b.event_id, b.version)));
    let (first, _) = check_ids(ends, batch.len())?;
    if last_event_id != EMPTY_EVENT_ID && first != last_event_id + 1 {
        return Err(batch_loss(NOT_CONTIGUOUS));
    }
    Ok(())
}

/// The ancestors of a branch forked from `branch`.
fn fork_ancestors(branch: &pb::HistoryBranch, fork_node_id: i64) -> Vec<pb::HistoryBranchRange> {
    if begin_node_id(branch) < fork_node_id {
        return history_branch::ranges(branch, fork_node_id);
    }
    // The fork node belongs to an ancestor.
    let mut ancestors = Vec::new();
    for ancestor in &branch.ancestors {
        let mut ancestor = ancestor.clone();
        let is_last = ancestor.end_node_id >= fork_node_id;
        if is_last {
            ancestor.end_node_id = fork_node_id;
        }
        ancestors.push(ancestor);
        if is_last {
            break;
        }
    }
    ancestors
}

/// The parts of `branch` that no other branch of the tree uses.
fn ranges_to_delete(
    branch: &pb::HistoryBranch,
    tree: &[pb::HistoryBranch],
) -> Vec<DeleteHistoryBranchRange> {
    // How far each branch is used by others.
    let mut used: HashMap<&str, i64> = HashMap::new();
    for other in tree.iter().filter(|b| b.branch_id != branch.branch_id) {
        used.insert(&other.branch_id, LAST_EVENT_ID);
        for ancestor in &other.ancestors {
            let end = used
                .entry(&ancestor.branch_id)
                .or_insert(ancestor.end_node_id);
            *end = ancestor.end_node_id.max(*end);
        }
    }
    let mut result = Vec::new();
    for range in history_branch::ranges(branch, LAST_EVENT_ID)
        .into_iter()
        .rev()
    {
        let used_until = used.get(range.branch_id.as_str()).copied();
        if used_until != Some(LAST_EVENT_ID) {
            result.push(DeleteHistoryBranchRange {
                begin_node_id: used_until.unwrap_or(range.begin_node_id),
                branch_id: range.branch_id,
            });
        }
        if used_until.is_some() {
            // Whoever uses this range uses its ancestors too.
            break;
        }
    }
    result
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct NodeMetadata {
    /// Index of the range that the node was read from.
    range: usize,
    node_id: i64,
    transaction_id: i64,
    prev_transaction_id: i64,
}

/// Go's `validateNodeChainAndTrim`: follows the chain of valid nodes from the last one, and returns
/// the nodes that would hide one of them because of a higher transaction ID. Fails if the chain is
/// incomplete.
fn nodes_to_trim(
    last_node_id: i64,
    last_transaction_id: i64,
    by_transaction: &HashMap<i64, NodeMetadata>,
) -> Result<Vec<NodeMetadata>> {
    let mut by_node: BTreeMap<i64, Vec<NodeMetadata>> = BTreeMap::new();
    for node in by_transaction.values() {
        by_node.entry(node.node_id).or_default().push(*node);
    }

    let mut node = by_transaction
        .get(&last_transaction_id)
        .filter(|node| node.node_id == last_node_id)
        .ok_or_else(|| {
            PersistenceError::Internal(format!(
                "unable to find or verify the tail history node, node ID: {last_node_id}, \
                 transaction ID: {last_transaction_id}"
            ))
        })?;
    let mut result = Vec::new();
    // A chain longer than the number of nodes is a cycle, on which Go never returns.
    for _ in 0..by_transaction.len() {
        let hiding = by_node[&node.node_id]
            .iter()
            .filter(|other| other.transaction_id > node.transaction_id);
        result.extend(hiding);
        if node.node_id == FIRST_EVENT_ID && node.prev_transaction_id == 0 {
            return Ok(result);
        }
        let previous = by_transaction.get(&node.prev_transaction_id);
        match previous.filter(|_| node.node_id > FIRST_EVENT_ID) {
            Some(previous) => node = previous,
            None => break,
        }
    }
    Err(PersistenceError::Internal(format!(
        "unable to back trace history node, node ID: {}, transaction ID: {}, prev transaction ID: {}",
        node.node_id, node.transaction_id, node.prev_transaction_id
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(branch_id: &str, begin_node_id: i64, end_node_id: i64) -> pb::HistoryBranchRange {
        pb::HistoryBranchRange {
            branch_id: branch_id.into(),
            begin_node_id,
            end_node_id,
        }
    }

    fn branch(branch_id: &str, ancestors: Vec<pb::HistoryBranchRange>) -> pb::HistoryBranch {
        pb::HistoryBranch {
            tree_id: "tree".into(),
            branch_id: branch_id.into(),
            ancestors,
        }
    }

    #[test]
    fn forks() {
        let b = branch("b", vec![range("r", 1, 5), range("a", 5, 9)]);
        let own = fork_ancestors(&b, 12);
        assert_eq!(own, [range("r", 1, 5), range("a", 5, 9), range("b", 9, 12)]);
        assert_eq!(fork_ancestors(&b, 9), [range("r", 1, 5), range("a", 5, 9)]);
        assert_eq!(fork_ancestors(&b, 7), [range("r", 1, 5), range("a", 5, 7)]);
        assert_eq!(fork_ancestors(&b, 3), [range("r", 1, 3)]);
    }

    #[test]
    fn deletes_unused_ranges() {
        fn deleted(target: &pb::HistoryBranch, tree: &[pb::HistoryBranch]) -> Vec<(String, i64)> {
            ranges_to_delete(target, tree)
                .into_iter()
                .map(|r| (r.branch_id, r.begin_node_id))
                .collect()
        }
        let root = branch("r", vec![]);
        let a = branch("a", vec![range("r", 1, 5)]);
        let b = branch("b", vec![range("r", 1, 8)]);
        let tree = [root.clone(), a.clone(), b.clone()];
        assert_eq!(deleted(&a, &tree), [("a".to_owned(), 5)]);
        // The root is still used up to node 8.
        assert_eq!(deleted(&root, &tree), [("r".to_owned(), 8)]);
        let last = deleted(&a, std::slice::from_ref(&a));
        assert_eq!(last, [("a".to_owned(), 5), ("r".to_owned(), 1)]);
    }

    fn node(node_id: i64, transaction_id: i64, prev_transaction_id: i64) -> HistoryNode {
        HistoryNode {
            node_id,
            transaction_id,
            prev_transaction_id,
            ..Default::default()
        }
    }

    #[test]
    fn filters_stale_nodes() {
        let nodes = vec![
            node(1, 10, 0),
            node(1, 5, 0),
            node(3, 7, 5),
            node(3, 12, 10),
        ];
        // Within a node ID the highest transaction comes first, so this order is not real.
        let ids = |nodes: Vec<HistoryNode>| -> Vec<i64> {
            nodes.iter().map(|n| n.transaction_id).collect()
        };
        assert_eq!(ids(valid_nodes(0, 0, nodes).unwrap()), [10, 12]);
        assert!(valid_nodes(3, 1, vec![node(2, 5, 0)]).is_err());
        assert!(valid_nodes(3, 1, vec![node(3, 5, 0)]).is_err());

        let nodes = vec![
            node(3, 7, 5),
            node(3, 12, 10),
            node(1, 5, 0),
            node(1, 10, 0),
        ];
        assert_eq!(ids(valid_nodes_reverse(0, 12, nodes).unwrap()), [12, 10]);
    }

    #[test]
    fn trims_nodes_that_hide_valid_ones() {
        let metadata = |n: HistoryNode| NodeMetadata {
            range: 0,
            node_id: n.node_id,
            transaction_id: n.transaction_id,
            prev_transaction_id: n.prev_transaction_id,
        };
        let nodes = [
            node(1, 1, 0),
            node(3, 5, 1),
            node(3, 9, 1),
            node(3, 4, 1),
            node(6, 7, 5),
        ];
        let all: HashMap<_, _> = nodes
            .map(|n| (n.transaction_id, metadata(n)))
            .into_iter()
            .collect();
        let trimmed = nodes_to_trim(6, 7, &all).unwrap();
        assert_eq!(trimmed, [metadata(node(3, 9, 1))]);
        assert!(nodes_to_trim(6, 8, &all).is_err());

        let mut broken = all.clone();
        broken.remove(&1);
        assert!(nodes_to_trim(6, 7, &broken).is_err());
    }

    #[test]
    fn page_tokens_follow_go() {
        let token = first_page(4, 0);
        assert_eq!(
            token::encode_json(&token).unwrap(),
            br#"{"LastEventID":4,"StoreToken":"","CurrentRangeIndex":-1,"FinalRangeIndex":0,"LastNodeID":0,"LastTransactionID":0}"#
        );
        // Go writes a nil slice as null.
        let from_go = br#"{"LastEventID":4,"StoreToken":null,"CurrentRangeIndex":1,"FinalRangeIndex":2,"LastNodeID":3,"LastTransactionID":9}"#;
        let mut token = parse_token(from_go, 0, 0).unwrap();
        assert_eq!((token.last_node_id, token.last_transaction_id), (3, 9));
        token = advance(token, false).unwrap();
        assert_eq!(token.current_range_index, 2);
        assert_eq!(advance(token, false), None);
    }

    #[test]
    fn batches() {
        let event = |event_id, version| StrippedHistoryEvent { event_id, version };
        assert!(validate_batch(&[event(3, 1), event(4, 1)], 2).is_ok());
        assert!(validate_batch(&[event(3, 1), event(4, 1)], 0).is_ok());
        assert!(validate_batch(&[event(3, 1), event(4, 1)], 1).is_err());
        assert!(validate_batch(&[event(3, 1), event(4, 2)], 2).is_err());
        assert!(validate_batch(&[event(3, 1), event(5, 1)], 2).is_err());
        assert_eq!(
            validate_batch(&[], 2),
            Err(PersistenceError::DataLoss(format!(
                "Potential data loss: {EMPTY_EVENTS}"
            )))
        );
    }
}
