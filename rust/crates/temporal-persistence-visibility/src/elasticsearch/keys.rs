//! Elasticsearch visibility keys shared by index, get and delete operations.

/// Elasticsearch limits document IDs to 512 bytes. Preserve the run ID, dropping
/// the separator too when there is no room for a workflow ID (Go GetDocID).
pub fn document_id(workflow_id: &str, run_id: &str) -> String {
    const LIMIT: usize = 512;
    if run_id.len() >= LIMIT - 1 {
        return run_id[..run_id.floor_char_boundary(LIMIT)].to_owned();
    }
    let end = workflow_id.floor_char_boundary(LIMIT - 1 - run_id.len());
    format!("{}~{run_id}", &workflow_id[..end])
}

/// Bulk index acknowledgements use this key. Deletes use the document ID.
pub fn visibility_task_key(shard_id: i32, task_id: i64) -> String {
    format!("{shard_id}~{task_id}")
}
