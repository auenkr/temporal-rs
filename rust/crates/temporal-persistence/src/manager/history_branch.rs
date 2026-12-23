//! Branch tokens and history tree records (`history_branch_util.go`).
//!
//! A branch token is a serialized `HistoryBranch`. Services treat it as opaque bytes, and fields
//! that this version does not know survive a fork.

use prost::Message;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::serialization::{FIRST_EVENT_ID, Stored, put_field};
use crate::time;
use crate::wire;

/// The token of a new branch. Without a branch ID it gets a random one.
pub fn new_history_branch(
    tree_id: impl Into<String>,
    branch_id: Option<String>,
    ancestors: Vec<pb::HistoryBranchRange>,
) -> Vec<u8> {
    pb::HistoryBranch {
        tree_id: tree_id.into(),
        branch_id: branch_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        ancestors,
    }
    .encode_to_vec()
}

pub fn parse_history_branch(token: &[u8]) -> Result<Stored<pb::HistoryBranch>> {
    Stored::from_blob(&DataBlob::proto3(token)).map_err(|e| {
        PersistenceError::InvalidArgument(format!("unable to parse branch token: {e}"))
    })
}

/// The first node that belongs to the branch itself and not to an ancestor.
pub fn begin_node_id(branch: &pb::HistoryBranch) -> i64 {
    branch
        .ancestors
        .last()
        .map_or(FIRST_EVENT_ID, |a| a.end_node_id)
}

/// Orders ancestors by end node and derives their begin nodes, which old tokens lack.
pub(super) fn sort_ancestors(ancestors: &mut [pb::HistoryBranchRange]) {
    ancestors.sort_by_key(|a| a.end_node_id);
    let mut begin = FIRST_EVENT_ID;
    for ancestor in ancestors {
        ancestor.begin_node_id = begin;
        begin = ancestor.end_node_id;
    }
}

/// The ranges that make up a branch: its ancestors, then its own nodes up to `end_node_id`.
pub(super) fn ranges(branch: &pb::HistoryBranch, end_node_id: i64) -> Vec<pb::HistoryBranchRange> {
    let mut ranges = branch.ancestors.clone();
    ranges.push(pb::HistoryBranchRange {
        branch_id: branch.branch_id.clone(),
        begin_node_id: begin_node_id(branch),
        end_node_id,
    });
    ranges
}

pub(super) fn to_wire(branch: &pb::HistoryBranch) -> wire::HistoryBranch {
    wire::HistoryBranch {
        tree_id: branch.tree_id.clone(),
        branch_id: branch.branch_id.clone(),
        ancestors: branch
            .ancestors
            .iter()
            .map(|a| wire::HistoryBranchRange {
                branch_id: a.branch_id.clone(),
                begin_node_id: a.begin_node_id,
                end_node_id: a.end_node_id,
            })
            .collect(),
    }
}

/// A `HistoryTreeInfo`. Built by hand because the message cannot hold the unknown fields of the
/// branch. Go still writes the deprecated branch token, and so does this.
pub(super) fn tree_info(
    token: &[u8],
    branch: &Stored<pb::HistoryBranch>,
    info: &str,
) -> Result<DataBlob> {
    let mut data = Vec::new();
    put_field(&mut data, 1, &branch.to_blob()?.data);
    put_field(&mut data, 2, &time::to_proto(time::now()).encode_to_vec());
    if !info.is_empty() {
        put_field(&mut data, 3, info.as_bytes());
    }
    put_field(&mut data, 4, token);
    Ok(DataBlob::proto3(data))
}

/// Identifies the run of a branch, so that a scavenger can delete the branch with its run.
pub fn build_garbage_cleanup_info(namespace_id: &str, workflow_id: &str, run_id: &str) -> String {
    format!("{namespace_id}:{workflow_id}:{run_id}")
}

/// Returns the namespace ID, workflow ID and run ID. The workflow ID may contain colons.
pub fn split_garbage_cleanup_info(info: &str) -> Result<(&str, &str, &str)> {
    info.split_once(':')
        .and_then(|(namespace_id, rest)| {
            let (workflow_id, run_id) = rest.rsplit_once(':')?;
            Some((namespace_id, workflow_id, run_id))
        })
        .ok_or_else(|| PersistenceError::Other(format!("not able to split info for {info}")))
}
