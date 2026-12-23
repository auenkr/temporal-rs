//! `go/common/persistence/sql/queue_v2.go`.

use std::sync::Arc;

use async_trait::async_trait;

use super::db::{args, Db, DbError, Dialect, Row, Tx};
use crate::blob::{DataBlob, EncodingType};
use crate::error::{PersistenceError, Result};
use crate::queue_v2_util as util;
use crate::store::QueueV2;
use crate::types::*;
use crate::wire;

const PARTITION: i64 = 0;

pub struct SqlQueueV2 {
    db: Arc<Db>,
}

fn unknown_encoding(encoding: &str) -> String {
    format!("unknown or unsupported encoding type {encoding}")
}

fn check_metadata_encoding(queue_type: i32, name: &str, encoding: &str) -> Result<()> {
    if EncodingType::parse(encoding) != Some(EncodingType::Proto3) {
        return Err(PersistenceError::Deserialization(format!(
            "queue with type {queue_type} and name {name} has invalid encoding: {}, supported \
             types: Proto3",
            unknown_encoding(encoding)
        )));
    }
    Ok(())
}

fn metadata_error(queue_type: i32, name: &str, e: DbError) -> PersistenceError {
    match e {
        DbError::NoRows => PersistenceError::NotFound(format!(
            "queue not found: type = {queue_type} and name = {name}"
        )),
        e => PersistenceError::Unavailable(format!(
            "failed to get metadata for queue with type: {queue_type} and name: {name}. \
             Error: {e}"
        )),
    }
}

/// The stored payload, with its encoding checked, from two columns starting at `i`.
fn metadata_blob(queue_type: i32, name: &str, row: &Row, i: usize) -> Result<DataBlob> {
    let read = || -> Result<_, DbError> { Ok((row.bytes(i)?, row.string(i + 1)?)) };
    let (data, encoding) = read().map_err(|e| metadata_error(queue_type, name, e))?;
    check_metadata_encoding(queue_type, name, &encoding)?;
    Ok(DataBlob::proto3(data))
}

fn last_id_sql(dialect: Dialect) -> String {
    let filter = "queue_type = ? AND queue_name = ? AND queue_partition = ?";
    let latest = format!(
        "SELECT message_id FROM queue_messages WHERE {filter} ORDER BY message_id DESC LIMIT 1"
    );
    match dialect {
        Dialect::Sqlite => latest,
        // Waiters see rows inserted meanwhile, so there may be more than one.
        Dialect::MySql => format!(
            "SELECT MAX(message_id) FROM queue_messages WHERE {filter} AND message_id >= \
             ({latest}) FOR UPDATE"
        ),
        Dialect::Postgres => format!(
            "SELECT message_id FROM queue_messages WHERE {filter} AND message_id >= ({latest}) \
             FOR UPDATE"
        ),
    }
}

fn last_id_args(dialect: Dialect, queue_type: i32, name: &str) -> Vec<super::db::Value> {
    let mut args = args![queue_type, name, PARTITION];
    if dialect != Dialect::Sqlite {
        args.extend(args![queue_type, name, PARTITION]);
    }
    args
}

fn last_id_result(row: Result<Row, DbError>) -> Result<Option<i64>, DbError> {
    match row {
        Ok(row) => row.opt_i64(0),
        Err(DbError::NoRows) => Ok(None),
        Err(e) => Err(e),
    }
}

async fn last_message_id(
    tx: &mut Tx<'_>,
    queue_type: i32,
    name: &str,
) -> Result<Option<i64>, DbError> {
    let dialect = tx.dialect();
    last_id_result(
        tx.query_one(
            &last_id_sql(dialect),
            last_id_args(dialect, queue_type, name),
        )
        .await,
    )
}

impl SqlQueueV2 {
    pub fn new(db: Arc<Db>) -> Self {
        Self { db }
    }

    async fn metadata(&self, queue_type: i32, name: &str) -> Result<wire::Queue> {
        let row = self
            .db
            .query_one(
                "SELECT metadata_payload, metadata_encoding FROM queues \
                 WHERE queue_type = ? AND queue_name = ?",
                args![queue_type, name],
            )
            .await
            .map_err(|e| metadata_error(queue_type, name, e))?;
        wire::decode(&metadata_blob(queue_type, name, &row, 0)?)
    }

    async fn range_delete(
        tx: &mut Tx<'_>,
        queue_type: i32,
        name: &str,
        max_id: i64,
    ) -> Result<Option<i64>> {
        let fail = |what: &str, e: &dyn std::fmt::Display| {
            PersistenceError::Unavailable(format!(
                "RangeDeleteMessages failed for queue with type: {queue_type} and name: {name}. \
                 {what}. Error: {e}"
            ))
        };
        let sql = format!(
            "SELECT metadata_payload, metadata_encoding FROM queues \
             WHERE queue_type = ? AND queue_name = ?{}",
            tx.dialect().for_update()
        );
        let row = tx
            .query_one(&sql, args![queue_type, name])
            .await
            .map_err(|e| metadata_error(queue_type, name, e))?;
        let blob = metadata_blob(queue_type, name, &row, 0)?;
        let queue: wire::Queue = wire::decode(&blob)?;
        let partition = util::partition(queue_type, name, &queue)
            .map_err(|e| fail("GetPartitionForQueueV2 operation failed", &e))?;
        let Some(last) = last_message_id(tx, queue_type, name)
            .await
            .map_err(|e| fail("failed to get MaxMessageID", &e))?
        else {
            return Ok(None);
        };
        let Some(range) = util::delete_range(max_id, partition.min_message_id, last) else {
            return Ok(Some(0));
        };
        if !util::has_only_known_fields(&blob.data) {
            return Err(fail(
                "UpdateQueueV2Metadata operation failed",
                &"the metadata has fields this version does not know and would lose",
            ));
        }
        tx.exec(
            "DELETE FROM queue_messages WHERE queue_type = ? AND queue_name = ? AND \
             queue_partition = ? AND message_id >= ? AND message_id <= ?",
            args![
                queue_type,
                name,
                PARTITION,
                range.min_message_id,
                range.max_message_id
            ],
        )
        .await
        .map_err(|e| fail("RangeDeleteFromQueueV2Messages operation failed", &e))?;
        tx.exec(
            "UPDATE queues SET metadata_payload = ?, metadata_encoding = ? \
             WHERE queue_type = ? AND queue_name = ?",
            args![
                util::encode_queue(range.new_min_message_id),
                EncodingType::Proto3.as_str(),
                queue_type,
                name
            ],
        )
        .await
        .map_err(|e| fail("UpdateQueueV2Metadata operation failed", &e))?;
        Ok(Some(range.messages_to_delete))
    }

    async fn queue_info(&self, queue_type: i32, row: &Row) -> Result<QueueInfo> {
        let name = row.string(0)?;
        let dialect = self.db.dialect();
        let last = last_id_result(
            self.db
                .query_one(
                    &last_id_sql(dialect),
                    last_id_args(dialect, queue_type, &name),
                )
                .await,
        )
        .map_err(|e| {
            PersistenceError::Unavailable(format!(
                "getLastMessageID operation failed for queue with type {queue_type} and name \
                 {name}. Error: {e}"
            ))
        })?;
        let (message_count, last_message_id) = match last {
            None => (0, EMPTY_QUEUE_MESSAGE_ID),
            Some(last) => {
                let queue = wire::decode(&metadata_blob(queue_type, &name, row, 1)?)?;
                let min = util::partition(queue_type, &name, &queue)?.min_message_id;
                (last - min + 1, last)
            }
        };
        Ok(QueueInfo {
            queue_name: name,
            message_count,
            last_message_id,
        })
    }
}

#[async_trait]
impl QueueV2 for SqlQueueV2 {
    async fn enqueue_message(
        &self,
        queue_type: i32,
        queue_name: &str,
        blob: &DataBlob,
    ) -> Result<i64> {
        const OP: &str = "EnqueueMessage";
        let fail = |what: &str, e: &dyn std::fmt::Display| {
            PersistenceError::Unavailable(format!(
                "EnqueueMessage failed for queue with type: {queue_type} and name: {queue_name}. \
                 {what}. Error: {e}"
            ))
        };
        self.metadata(queue_type, queue_name).await?;
        let mut tx = self
            .db
            .begin(OP)
            .await
            .map_err(|e| fail("BeginTx operation failed", &e))?;
        let result = async {
            let id = last_message_id(&mut tx, queue_type, queue_name)
                .await
                .map_err(|e| fail("failed to get last messageId", &e))?
                .map_or(util::FIRST_QUEUE_MESSAGE_ID, |last| last + 1);
            tx.exec(
                "INSERT INTO queue_messages (queue_type, queue_name, queue_partition, \
                 message_id, message_payload, message_encoding) VALUES (?, ?, ?, ?, ?, ?)",
                args![
                    queue_type,
                    queue_name,
                    PARTITION,
                    id,
                    &blob.data,
                    blob.encoding_type.as_str()
                ],
            )
            .await
            .map_err(|e| fail("InsertIntoQueueV2Messages operation failed", &e))?;
            Ok(id)
        }
        .await;
        tx.finish(OP, result).await
    }

    async fn read_messages(
        &self,
        queue_type: i32,
        queue_name: &str,
        page: &PageRequest,
    ) -> Result<ReadMessagesResponse> {
        if page.page_size <= 0 {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "non-positive page size for reading queue messages".into(),
            ));
        }
        let queue = self.metadata(queue_type, queue_name).await?;
        let min_id =
            util::min_message_id_to_read(queue_type, queue_name, &page.next_page_token, &queue)?;
        let rows = self
            .db
            .query(
                "SELECT message_id, message_payload, message_encoding FROM queue_messages \
                 WHERE queue_type = ? AND queue_name = ? AND queue_partition = ? AND \
                 message_id >= ? ORDER BY message_id ASC LIMIT ?",
                args![queue_type, queue_name, PARTITION, min_id, page.page_size],
            )
            .await
            .and_then(|rows| {
                rows.iter()
                    .map(|r| Ok((r.i64(0)?, r.bytes(1)?, r.string(2)?)))
                    .collect::<Result<Vec<_>, _>>()
            })
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "ReadMessages failed for queue with type: {queue_type} and name: \
                     {queue_name}. RangeSelectFromQueueV2Messages operation failed. Error: {e}"
                ))
            })?;
        let messages = rows
            .into_iter()
            .map(|(id, data, encoding)| {
                let encoding_type = EncodingType::parse(&encoding)
                    .ok_or_else(|| PersistenceError::Deserialization(unknown_encoding(&encoding)))?;
                Ok(QueueV2Message {
                    id,
                    data: DataBlob::new(data, encoding_type),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ReadMessagesResponse {
            next_page_token: util::next_read_messages_token(messages.last().map(|m| m.id)),
            messages,
        })
    }

    async fn create_queue(&self, queue_type: i32, queue_name: &str) -> Result<()> {
        self.db
            .exec(
                "INSERT INTO queues (queue_type, queue_name, metadata_payload, \
                 metadata_encoding) VALUES (?, ?, ?, ?)",
                args![
                    queue_type,
                    queue_name,
                    util::encode_queue(util::FIRST_QUEUE_MESSAGE_ID),
                    EncodingType::Proto3.as_str()
                ],
            )
            .await
            .map(|_| ())
            .map_err(|e| match e {
                DbError::Dup(_) => PersistenceError::QueueAlreadyExists(format!(
                    "queue type {queue_type} and name {queue_name}"
                )),
                e => PersistenceError::Unavailable(format!(
                    "CreateQueue failed for queue with type: {queue_type} and name: \
                     {queue_name}. InsertIntoQueueV2Metadata operation failed. Error: {e}"
                )),
            })
    }

    async fn range_delete_messages(
        &self,
        queue_type: i32,
        queue_name: &str,
        inclusive_max_message_id: i64,
    ) -> Result<Option<i64>> {
        const OP: &str = "RangeDeleteMessages";
        if inclusive_max_message_id < util::FIRST_QUEUE_MESSAGE_ID {
            return Err(PersistenceError::InvalidPersistenceRequest(format!(
                "max message id for queue range delete is invalid: id is \
                 {inclusive_max_message_id} but must be >= {}",
                util::FIRST_QUEUE_MESSAGE_ID
            )));
        }
        let mut tx = self.db.begin(OP).await?;
        let result =
            Self::range_delete(&mut tx, queue_type, queue_name, inclusive_max_message_id).await;
        tx.finish(OP, result).await
    }

    async fn list_queues(
        &self,
        queue_type: i32,
        page: &PageRequest,
    ) -> Result<ListQueuesResponse> {
        if page.page_size <= 0 {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "non-positive page size for listing queues".into(),
            ));
        }
        let offset = util::list_queues_offset(&page.next_page_token)?;
        let rows = self
            .db
            .query(
                "SELECT queue_name, metadata_payload, metadata_encoding FROM queues \
                 WHERE queue_type = ? LIMIT ? OFFSET ?",
                args![queue_type, page.page_size, offset],
            )
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "ListQueues failed for type: {queue_type}. SelectNameFromQueueV2Metadata \
                     operation failed. Error: {e}"
                ))
            })?;
        let mut queues = Vec::with_capacity(rows.len());
        for row in &rows {
            queues.push(self.queue_info(queue_type, row).await?);
        }
        let next_page_token = if queues.is_empty() {
            Vec::new()
        } else {
            util::next_list_queues_token(offset + queues.len() as i64)
        };
        Ok(ListQueuesResponse {
            queues,
            next_page_token,
        })
    }
}
