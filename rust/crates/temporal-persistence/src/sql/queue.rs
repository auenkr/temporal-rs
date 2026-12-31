//! `go/common/persistence/sql/queue.go`: the namespace replication queue.

use std::sync::Arc;

use async_trait::async_trait;
use sqlx::Row as _;

use super::db::{Db, DbError, Dialect, Row, Tx, args};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::store::Queue;
use crate::token;
use crate::types::*;

pub struct SqlQueue {
    db: Arc<Db>,
    queue_type: i32,
}

fn unavailable(e: PersistenceError) -> PersistenceError {
    PersistenceError::Unavailable(e.to_string())
}

/// The highest message ID of a queue. The lock makes concurrent enqueues wait for each other.
async fn last_message_id(tx: &mut Tx<'_>, queue_type: i32) -> Result<Option<i64>, DbError> {
    let column = match tx.dialect() {
        // Waiters see rows inserted meanwhile, so there may be more than one.
        Dialect::MySql => "MAX(message_id)",
        _ => "message_id",
    };
    let sql = format!(
        "SELECT {column} FROM queue WHERE message_id >= (SELECT message_id FROM queue \
         WHERE queue_type = ? ORDER BY message_id DESC LIMIT 1){}",
        tx.dialect().for_update()
    );
    match tx.query_one(&sql, args![queue_type]).await {
        Ok(row) => row.opt_i64(0),
        Err(DbError::NoRows) => Ok(None),
        Err(e) => Err(e),
    }
}

async fn insert_message(
    tx: &mut Tx<'_>,
    queue_type: i32,
    message_id: i64,
    blob: &DataBlob,
) -> Result<()> {
    tx.exec(
        "INSERT INTO queue (queue_type, message_id, message_payload, message_encoding) \
         VALUES (?, ?, ?, ?)",
        args![
            queue_type,
            message_id,
            &blob.data,
            blob.encoding_type.as_str()
        ],
    )
    .await?;
    Ok(())
}

impl SqlQueue {
    pub fn new(db: Arc<Db>, queue_type: i32) -> Self {
        Self { db, queue_type }
    }

    fn dlq_type(&self) -> i32 {
        -self.queue_type
    }

    async fn enqueue(&self, op: &str, queue_type: i32, what: &str, blob: &DataBlob) -> Result<i64> {
        let mut tx = self.db.begin(op).await.map_err(unavailable)?;
        let result = async {
            let last = last_message_id(&mut tx, queue_type)
                .await
                .map_err(|e| PersistenceError::Other(format!("{what}: {e}")))?;
            let id = last.unwrap_or(EMPTY_QUEUE_MESSAGE_ID) + 1;
            insert_message(&mut tx, queue_type, id, blob).await?;
            Ok(id)
        }
        .await;
        tx.finish(op, result).await.map_err(unavailable)
    }

    async fn read(
        &self,
        queue_type: i32,
        after: i64,
        up_to: i64,
        page_size: i32,
    ) -> Result<Vec<QueueMessage>, DbError> {
        self.db
            .query(
                "SELECT message_id, message_payload, message_encoding FROM queue \
                 WHERE queue_type = ? AND message_id > ? AND message_id <= ? \
                 ORDER BY message_id ASC LIMIT ?",
                args![queue_type, after, up_to, page_size],
            )
            .await?
            .iter()
            .map(|r| {
                Ok(QueueMessage {
                    queue_type,
                    id: r.i64(0)?,
                    data: r.bytes(1)?,
                    encoding: r.string(2)?,
                })
            })
            .collect()
    }

    async fn delete(&self, queue_type: i32, after: i64, up_to: i64) -> Result<(), DbError> {
        self.db
            .exec(
                "DELETE FROM queue WHERE queue_type = ? AND message_id > ? AND message_id <= ?",
                args![queue_type, after, up_to],
            )
            .await
            .map(|_| ())
    }

    async fn read_metadata(&self, queue_type: i32) -> Result<QueueMetadata, DbError> {
        let row = self
            .db
            .query_one(
                "SELECT data, data_encoding, version FROM queue_metadata WHERE queue_type = ?",
                args![queue_type],
            )
            .await?;
        // SQLite promotes an overflowing increment to REAL. Go rejects that
        // value on scan, while an unchecked integer decode would clamp it.
        let version = match &row {
            Row::Sqlite(r) => r.try_get(2).map_err(|e| DbError::Other(e.to_string()))?,
            _ => row.i64(2)?,
        };
        Ok(QueueMetadata {
            blob: row.blob(0)?,
            version,
        })
    }

    async fn write_metadata(
        &self,
        op: &str,
        queue_type: i32,
        blob: &DataBlob,
        version: i64,
        conflict: impl Fn(i64) -> PersistenceError + Send + Sync,
    ) -> Result<()> {
        let mut tx = self.db.begin(op).await.map_err(unavailable)?;
        let result = match tx
            .exec(
                "UPDATE queue_metadata SET data = ?, data_encoding = ?, version = version + 1 \
                 WHERE queue_type = ? AND version = ?",
                args![&blob.data, blob.encoding_type.as_str(), queue_type, version],
            )
            .await
        {
            Ok(1) => Ok(()),
            Ok(rows) => Err(conflict(rows)),
            Err(e) => Err(PersistenceError::Unavailable(format!(
                "{op} operation failed. Error {e}"
            ))),
        };
        tx.finish(op, result).await.map_err(unavailable)
    }

    async fn init_metadata(
        &self,
        op: &str,
        what: &str,
        queue_type: i32,
        blob: &DataBlob,
    ) -> Result<()> {
        match self.read_metadata(queue_type).await {
            Ok(_) => return Ok(()),
            Err(DbError::NoRows) => {}
            Err(e) => return Err(e.into()),
        }
        let rows = self
            .db
            .exec(
                "INSERT INTO queue_metadata (queue_type, data, data_encoding, version) \
                 VALUES (?, ?, ?, 0)",
                args![queue_type, &blob.data, blob.encoding_type.as_str()],
            )
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!("{op} operation failed. Error {e}"))
            })?;
        if rows != 1 {
            return Err(PersistenceError::Other(format!(
                "rowsAffected returned {rows} {what} metadata instead of one"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Queue for SqlQueue {
    async fn init(&self, blob: &DataBlob) -> Result<()> {
        self.init_metadata("initializeQueueMetadata", "queue", self.queue_type, blob)
            .await?;
        self.init_metadata("initializeDLQMetadata", "DLQ", self.dlq_type(), blob)
            .await
    }

    async fn enqueue_message(&self, blob: &DataBlob) -> Result<()> {
        self.enqueue(
            "EnqueueMessage",
            self.queue_type,
            "failed to get last enqueued message id",
            blob,
        )
        .await
        .map(|_| ())
    }

    async fn read_messages(
        &self,
        last_message_id: i64,
        max_count: i32,
    ) -> Result<Vec<QueueMessage>> {
        Ok(self
            .read(
                self.queue_type,
                last_message_id,
                MAX_QUEUE_MESSAGE_ID,
                max_count,
            )
            .await?)
    }

    async fn delete_messages_before(&self, message_id: i64) -> Result<()> {
        self.delete(self.queue_type, EMPTY_QUEUE_MESSAGE_ID, message_id - 1)
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "DeleteMessagesBefore operation failed. Error {e}"
                ))
            })
    }

    async fn update_ack_level(&self, metadata: &QueueMetadata) -> Result<()> {
        self.write_metadata(
            "UpdateAckLevel",
            self.queue_type,
            &metadata.blob,
            metadata.version,
            |_| {
                PersistenceError::ConditionFailed(
                    "UpdateAckLevel operation encountered concurrent write.".into(),
                )
            },
        )
        .await
    }

    async fn get_ack_levels(&self) -> Result<QueueMetadata> {
        self.read_metadata(self.queue_type).await.map_err(|e| {
            PersistenceError::Unavailable(format!("GetAckLevels operation failed. Error {e}"))
        })
    }

    /// Returns the ID that was written. Go returns 1 for the first message, whose ID is 0, and
    /// reports the real one on the side for its metric.
    async fn enqueue_message_to_dlq(&self, blob: &DataBlob) -> Result<i64> {
        self.enqueue(
            "EnqueueMessageToDLQ",
            self.dlq_type(),
            "failed to get last enqueued message id from DLQ",
            blob,
        )
        .await
    }

    async fn read_messages_from_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: i32,
        page_token: &[u8],
    ) -> Result<(Vec<QueueMessage>, Vec<u8>)> {
        let first = if page_token.is_empty() {
            first_message_id
        } else {
            token::decode_i64(page_token).map_err(|_| {
                // Go formats a byte slice with %v, separating decimal bytes with spaces.
                let bytes = format!("{page_token:?}").replace(',', "");
                PersistenceError::Internal(format!("invalid next page token {bytes}"))
            })?
        };
        let messages = self
            .read(self.dlq_type(), first, last_message_id, page_size)
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "ReadMessagesFromDLQ operation failed. Error {e}"
                ))
            })?;
        let next = match messages.last() {
            Some(last) if messages.len() as i64 >= i64::from(page_size) => {
                token::encode_i64(last.id)
            }
            _ => Vec::new(),
        };
        Ok((messages, next))
    }

    async fn delete_message_from_dlq(&self, message_id: i64) -> Result<()> {
        self.db
            .exec(
                "DELETE FROM queue WHERE queue_type = ? AND message_id = ?",
                args![self.dlq_type(), message_id],
            )
            .await
            .map(|_| ())
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "DeleteMessageFromDLQ operation failed. Error {e}"
                ))
            })
    }

    async fn range_delete_messages_from_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
    ) -> Result<()> {
        self.delete(self.dlq_type(), first_message_id, last_message_id)
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "RangeDeleteMessagesFromDLQ operation failed. Error {e}"
                ))
            })
    }

    async fn delete_unchanged_messages_from_dlq(&self, messages: &[QueueMessage]) -> Result<i64> {
        const OP: &str = "DeleteUnchangedMessagesFromDLQ";
        let mut tx = self.db.begin(OP).await.map_err(unavailable)?;
        let result = async {
            let mut deleted = 0;
            for message in messages {
                deleted += tx
                    .exec(
                        "DELETE FROM queue WHERE queue_type = ? AND message_id = ? \
                         AND message_payload = ? AND message_encoding = ?",
                        args![
                            self.dlq_type(),
                            message.id,
                            &message.data,
                            &message.encoding
                        ],
                    )
                    .await?;
            }
            Ok(deleted)
        }
        .await;
        tx.finish(OP, result).await.map_err(unavailable)
    }

    /// Go ignores the caller's version and expects 0, so with Go only the first update succeeds.
    /// Honouring the version accepts everything Go accepts.
    async fn update_dlq_ack_level(&self, metadata: &QueueMetadata) -> Result<()> {
        self.write_metadata(
            "UpdateDLQAckLevel",
            self.dlq_type(),
            &metadata.blob,
            metadata.version,
            |rows| {
                PersistenceError::Other(format!(
                    "rowsAffected returned {rows} DLQ metadata instead of one"
                ))
            },
        )
        .await
    }

    async fn get_dlq_ack_levels(&self) -> Result<QueueMetadata> {
        self.read_metadata(self.dlq_type()).await.map_err(|e| {
            PersistenceError::Unavailable(format!("GetDLQAckLevels operation failed. Error {e}"))
        })
    }
}
