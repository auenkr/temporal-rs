//! `go/common/persistence/sql/task_user_data.go`.

use super::db::{Db, DbError, Tx, args, placeholders, values};
use crate::error::{PersistenceError, Result};
use crate::token::{self, UserDataToken};
use crate::types::*;
use crate::uuid_bytes;

fn parse_namespace(id: &str) -> Result<Vec<u8>> {
    uuid_bytes::parse(id).map_err(|e| {
        PersistenceError::Internal(format!("failed to parse namespace ID as UUID: {e}"))
    })
}

fn namespace(id: &str) -> Result<Vec<u8>> {
    uuid_bytes::parse(id).map_err(|e| PersistenceError::Internal(e.to_string()))
}

pub async fn get(db: &Db, namespace_id: &str, task_queue: &str) -> Result<TaskQueueUserData> {
    let ns = parse_namespace(namespace_id)?;
    db.query_one(
        "SELECT data, data_encoding, version FROM task_queue_user_data \
         WHERE namespace_id = ? AND task_queue_name = ?",
        args![ns, task_queue],
    )
    .await
    .and_then(|r| {
        Ok(TaskQueueUserData {
            user_data: r.blob(0)?,
            version: r.i64(2)?,
        })
    })
    .map_err(|e| match e {
        DbError::NoRows => PersistenceError::NotFound(format!(
            "task queue user data not found for {namespace_id}.{task_queue}"
        )),
        e => e.into(),
    })
}

/// All updates commit together. If one fails, only that one is marked as conflicting.
pub async fn update(db: &Db, request: &mut UpdateTaskQueueUserDataRequest) -> Result<()> {
    const OP: &str = "UpdateTaskQueueUserData";
    let ns = parse_namespace(&request.namespace_id)?;
    let mut result = Ok(());
    match db.begin(OP).await {
        Ok(mut tx) => {
            for (task_queue, update) in &mut request.updates {
                result = update_one(&mut tx, &ns, task_queue, update).await;
                if result.is_err() {
                    break;
                }
            }
            result = tx.finish(OP, result).await;
        }
        Err(e) => result = Err(e),
    }
    for update in request.updates.values_mut() {
        update.applied = result.is_ok();
    }
    result
}

async fn update_one(
    tx: &mut Tx<'_>,
    ns: &[u8],
    task_queue: &str,
    update: &mut TaskQueueUserDataUpdate,
) -> Result<()> {
    let data = &update.user_data.data;
    let encoding = update.user_data.encoding_type.as_str();
    let written = if update.version == 0 {
        tx.exec(
            "INSERT INTO task_queue_user_data (namespace_id, task_queue_name, data, \
             data_encoding, version) VALUES (?, ?, ?, ?, 1)",
            args![ns, task_queue, data, encoding],
        )
        .await
    } else {
        tx.exec(
            "UPDATE task_queue_user_data SET data = ?, data_encoding = ?, version = ? \
             WHERE namespace_id = ? AND task_queue_name = ? AND version = ?",
            args![
                data,
                encoding,
                // Both Go plugins increment the signed version before the SQL CAS.
                update.version.wrapping_add(1),
                ns,
                task_queue,
                update.version
            ],
        )
        .await
    };
    let conflict = match written {
        Ok(1) => None,
        Ok(_) => Some("Expected exactly one row to be updated".into()),
        Err(DbError::Dup(m)) => Some(m),
        Err(e) => return Err(e.into()),
    };
    if let Some(msg) = conflict {
        update.conflicting = true;
        return Err(PersistenceError::ConditionFailed(msg));
    }

    if !update.build_ids_added.is_empty() {
        let mut args = Vec::with_capacity(update.build_ids_added.len() * 3);
        for id in &update.build_ids_added {
            args.extend(args![ns, id, task_queue]);
        }
        let sql = format!(
            "INSERT INTO build_id_to_task_queue (namespace_id, build_id, task_queue_name) \
             VALUES {}",
            values(update.build_ids_added.len(), 3)
        );
        tx.exec(&sql, args).await?;
    }
    if !update.build_ids_removed.is_empty() {
        let mut args = args![ns, task_queue];
        args.extend(update.build_ids_removed.iter().map(Into::into));
        let sql = format!(
            "DELETE FROM build_id_to_task_queue WHERE namespace_id = ? AND task_queue_name = ? \
             AND build_id IN ({})",
            placeholders(update.build_ids_removed.len())
        );
        tx.exec(&sql, args).await?;
    }
    Ok(())
}

pub async fn list(
    db: &Db,
    request: &ListTaskQueueUserDataEntriesRequest,
) -> Result<ListTaskQueueUserDataEntriesResponse> {
    let ns = namespace(&request.namespace_id)?;
    let after = if request.next_page_token.is_empty() {
        String::new()
    } else {
        token::decode_json::<UserDataToken>(&request.next_page_token)?.last_task_queue_name
    };
    // Go omits the ORDER BY, but its paging relies on this order.
    let entries = db
        .query(
            "SELECT task_queue_name, data, data_encoding, version FROM task_queue_user_data \
             WHERE namespace_id = ? AND task_queue_name > ? ORDER BY task_queue_name LIMIT ?",
            args![ns, after, request.page_size],
        )
        .await
        .and_then(|rows| {
            rows.iter()
                .map(|r| {
                    Ok(TaskQueueUserDataEntry {
                        task_queue: r.string(0)?,
                        data: r.blob(1)?,
                        version: r.i64(3)?,
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .map_err(|e| {
            PersistenceError::Unavailable(format!(
                "ListTaskQueueUserDataEntries operation failed. Failed to get rows. Error: {e}"
            ))
        })?;
    let next_page_token = match entries.last() {
        Some(last) if entries.len() as i64 == i64::from(request.page_size) => {
            token::encode_json(&UserDataToken {
                last_task_queue_name: last.task_queue.clone(),
            })?
        }
        _ => Vec::new(),
    };
    Ok(ListTaskQueueUserDataEntriesResponse {
        entries,
        next_page_token,
    })
}

pub async fn by_build_id(db: &Db, namespace_id: &str, build_id: &str) -> Result<Vec<String>> {
    let ns = namespace(namespace_id)?;
    let rows = db
        .query(
            "SELECT task_queue_name FROM build_id_to_task_queue \
             WHERE namespace_id = ? AND build_id = ?",
            args![ns, build_id],
        )
        .await?;
    Ok(rows.iter().map(|r| r.string(0)).collect::<Result<_, _>>()?)
}

pub async fn count_by_build_id(db: &Db, namespace_id: &str, build_id: &str) -> Result<i64> {
    let ns = namespace(namespace_id)?;
    Ok(db
        .query_one(
            "SELECT COUNT(*) FROM build_id_to_task_queue WHERE namespace_id = ? AND build_id = ?",
            args![ns, build_id],
        )
        .await?
        .i64(0)?)
}
