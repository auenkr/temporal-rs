//! Authoritative evidence for the isolated PostgreSQL fixture.
use super::{Evidence, Export, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use sqlx::{Connection, PgConnection};
use std::collections::BTreeSet;
use temporal_persistence::{DataBlob, serialization::deserialize_events};
use temporal_proto::temporal::api::{enums::v1::WorkflowExecutionStatus, history::v1::History};
use temporal_proto::temporal::server::api::{
    enums::v1::WorkflowExecutionState as State,
    persistence::v1::{
        ArchivalTaskInfo, HistoryBranch, HistoryTreeInfo, WorkflowExecutionInfo,
        WorkflowExecutionState,
    },
};
use uuid::Uuid;

#[derive(PartialEq)]
pub(super) struct Snapshot {
    pub(super) export: Export,
    versions: Vec<(i64, i64, bytes::Bytes)>,
    lineage: Vec<Vec<u8>>,
}

// A token describes flattened [begin,end) node ranges. Check each source
// against its own tree row before trusting the range delegated by the leaf.
async fn reconstruct(
    db: &mut PgConnection,
    shard: i32,
    branch: &HistoryBranch,
    next: i64,
    lineage: &mut Vec<Vec<u8>>,
) -> Result<History> {
    let tree = Uuid::parse_str(&branch.tree_id)?;
    let mut seen = BTreeSet::new();
    let mut history = History::default();
    let mut begin = 1;
    for index in 0..=branch.ancestors.len() {
        let (id, end) = match branch.ancestors.get(index) {
            Some(range) => {
                if range.begin_node_id != begin || range.end_node_id >= next {
                    return Err("invalid ancestor range".into());
                }
                (&range.branch_id, range.end_node_id)
            }
            None => (&branch.branch_id, next),
        };
        let bid = Uuid::parse_str(id)?;
        if end <= begin || !seen.insert(bid) {
            return Err("ambiguous ancestry".into());
        }
        let bytes = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT data FROM history_tree WHERE shard_id=$1 AND tree_id=$2 AND branch_id=$3
             AND lower(data_encoding)='proto3'",
        )
        .bind(shard)
        .bind(tree.as_bytes().as_slice())
        .bind(bid.as_bytes().as_slice())
        .fetch_optional(&mut *db)
        .await?
        .ok_or("missing branch metadata")?;
        let meta = HistoryTreeInfo::decode(bytes.as_slice())?;
        let stored = meta.branch_info.ok_or("missing branch info")?;
        #[allow(deprecated)]
        let legacy = meta.branch_token;
        if stored.tree_id != branch.tree_id
            || &stored.branch_id != id
            || stored.ancestors != branch.ancestors[..index]
            || (!legacy.is_empty() && HistoryBranch::decode(&legacy[..])? != stored)
        {
            return Err("inconsistent branch metadata".into());
        }
        lineage.push(bytes);
        let mut previous = begin - 1;
        loop {
            let page = sqlx::query_as::<_, (i64, String, Vec<u8>, i64)>(
                "SELECT node_id,data_encoding,data,count(*) OVER (PARTITION BY node_id)
                 FROM history_node WHERE shard_id=$1 AND tree_id=$2 AND branch_id=$3
                 AND node_id>$4 AND node_id<$5 ORDER BY node_id,txn_id LIMIT 1",
            )
            .bind(shard)
            .bind(tree.as_bytes().as_slice())
            .bind(bid.as_bytes().as_slice())
            .bind(previous)
            .bind(end)
            .fetch_optional(&mut *db)
            .await?;
            let Some((node, encoding, data, copies)) = page else {
                break;
            };
            if node != history.events.len() as i64 + 1
                || copies != 1
                || !encoding.eq_ignore_ascii_case("proto3")
            {
                return Err("missing or ambiguous history node".into());
            }
            let batch = deserialize_events(&DataBlob::proto3(data))?;
            if batch.is_empty()
                || batch
                    .iter()
                    .enumerate()
                    .any(|(i, e)| e.event_id != node + i as i64 || e.event_id >= end)
            {
                return Err("batch crosses branch boundary or has a gap".into());
            }
            history.events.extend(batch);
            previous = node;
        }
        if history.events.len() as i64 != end - 1 {
            return Err("truncated history".into());
        }
        begin = end;
    }
    Ok(history)
}

pub(super) async fn read(db: &mut PgConnection, name: &str, namespace: Uuid) -> Result<Snapshot> {
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let mut rows = Vec::new();
    let mut versions = Vec::new();
    let mut lineage = Vec::new();
    let mut offset = 0_i64;
    loop {
        let page = sqlx::query_as::<_, (i32, i64, String, Vec<u8>)>(
            "SELECT shard_id,task_id,data_encoding,data FROM history_scheduled_tasks
             WHERE category_id=5 ORDER BY shard_id,visibility_timestamp,task_id LIMIT 1 OFFSET $1",
        )
        .bind(offset)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((shard, id, encoding, bytes)) = page else {
            break;
        };
        offset += 1;
        if !encoding.eq_ignore_ascii_case("proto3") {
            return Err("unsupported task encoding".into());
        }
        let task = ArchivalTaskInfo::decode(bytes.as_slice())?;
        if Uuid::parse_str(&task.namespace_id)? != namespace {
            continue;
        }
        if task.task_id != id {
            return Err("task identity mismatch".into());
        }
        let run = Uuid::parse_str(&task.run_id)?;
        let (next, record, version, info, state) = sqlx::query_as::<
            _,
            (i64, i64, i64, Vec<u8>, Vec<u8>),
        >(
            "SELECT next_event_id,db_record_version,last_write_version,data,state FROM executions
             WHERE shard_id=$1 AND namespace_id=$2 AND workflow_id=$3 AND run_id=$4
             AND lower(data_encoding)='proto3' AND lower(state_encoding)='proto3'",
        )
        .bind(shard)
        .bind(namespace.as_bytes().as_slice())
        .bind(&task.workflow_id)
        .bind(run.as_bytes().as_slice())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or("missing exact execution")?;
        let info = WorkflowExecutionInfo::decode(info.as_slice())?;
        let state = WorkflowExecutionState::decode(state.as_slice())?;
        if info.namespace_id != task.namespace_id
            || info.workflow_id != task.workflow_id
            || state.run_id != task.run_id
            || state.state() != State::Completed
            || state.status() != WorkflowExecutionStatus::Terminated
            || version != task.version
            || next < 2
        {
            return Err("execution identity or version mismatch".into());
        }
        let histories = info.version_histories.ok_or("missing version histories")?;
        let current = histories
            .histories
            .get(usize::try_from(histories.current_version_history_index)?)
            .ok_or("missing current version history")?;
        let last = current.items.last().ok_or("missing close version")?;
        if last.event_id != next - 1 || last.version != version {
            return Err("incomplete close evidence".into());
        }
        let branch = HistoryBranch::decode(current.branch_token.as_ref())?;
        if branch.ancestors.is_empty() && branch.tree_id != task.run_id {
            return Err("unexpected root tree identity".into());
        }
        let history = reconstruct(&mut tx, shard, &branch, next, &mut lineage).await?;
        let mut start = 0;
        for item in &current.items {
            let end = usize::try_from(item.event_id)?;
            if end <= start
                || end > history.events.len()
                || history.events[start..end]
                    .iter()
                    .any(|event| event.version != item.version)
            {
                return Err("history version mismatch".into());
            }
            start = end;
        }
        versions.push((record, version, current.branch_token.clone()));
        rows.push(Evidence {
            shard,
            task: STANDARD.encode(bytes),
            history: STANDARD.encode(history.encode_to_vec()),
        });
    }
    tx.rollback().await?;
    Ok(Snapshot {
        export: Export {
            namespace: name.to_owned(),
            namespace_id: namespace.to_string(),
            runs: rows,
        },
        versions,
        lineage,
    })
}
