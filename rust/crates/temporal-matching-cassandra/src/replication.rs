use super::*;
use std::collections::BTreeMap;
use temporal_persistence::serialization::{decode, encode_queue_metadata};
use temporal_persistence::store::Queue;
use temporal_proto::temporal::server::api::persistence::v1::QueueMetadata as AckLevels;

const MAIN: i32 = NAMESPACE_REPLICATION_QUEUE_TYPE;
const DLQ: i32 = -MAIN;
const MESSAGES: &str = "SELECT message_id,message_payload,message_encoding FROM queue WHERE queue_type=? AND message_id>?";

fn messages(result: QueryResult, queue_type: i32) -> Result<Vec<QueueMessage>> {
    let rows = result.into_rows_result().map_err(unavailable)?;
    rows.rows::<(i64, Vec<u8>, Option<String>)>()
        .map_err(unavailable)?
        .map(|row| {
            let (id, data, encoding) = row.map_err(unavailable)?;
            let encoding = encoding
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| "Proto3".into());
            Ok(QueueMessage {
                queue_type,
                id,
                data,
                encoding,
            })
        })
        .collect()
}

impl CassandraQueues {
    async fn enqueue(&self, kind: i32, blob: &DataBlob) -> Result<i64> {
        let result = self
            .session
            .query_unpaged(
                "SELECT message_id FROM queue WHERE queue_type=? ORDER BY message_id DESC LIMIT 1",
                (kind,),
            )
            .await
            .map_err(driver_error)?;
        let last = result
            .into_rows_result()
            .map_err(unavailable)?
            .maybe_first_row::<(i64,)>()
            .map_err(unavailable)?
            .map_or(EMPTY_QUEUE_MESSAGE_ID, |row| row.0);
        let id = last.wrapping_add(1);
        let query = "INSERT INTO queue (queue_type,message_id,message_payload,message_encoding) \
                     VALUES (?,?,?,?) IF NOT EXISTS";
        let args = (kind, id, &blob.data, blob.encoding_type.as_str());
        let result = self
            .session
            .query_unpaged(query, args)
            .await
            .map_err(driver_error)?;
        applied(result, "EnqueueMessage", "namespace replication")?;
        Ok(id)
    }

    async fn metadata(&self, kind: i32) -> Result<QueueMetadata> {
        let query = "SELECT cluster_ack_level,data,data_encoding,version FROM queue_metadata WHERE queue_type=?";
        let result = self
            .session
            .query_unpaged(query, (kind,))
            .await
            .map_err(driver_error)?;
        let (levels, data, encoding, version) = result
            .into_rows_result()
            .map_err(unavailable)?
            .maybe_first_row::<(
                Option<BTreeMap<String, i64>>,
                Option<Vec<u8>>,
                Option<String>,
                i64,
            )>()
            .map_err(unavailable)?
            .ok_or_else(|| PersistenceError::NotFound("queue metadata not found".into()))?;
        let blob = if let Some(cluster_ack_levels) = levels {
            encode_queue_metadata(&AckLevels { cluster_ack_levels })?
        } else if let (Some(data), Some(encoding)) = (data, encoding) {
            DataBlob::from_row(data, &encoding)
        } else {
            encode_queue_metadata(&AckLevels::default())?
        };
        Ok(QueueMetadata { blob, version })
    }

    async fn update_levels(&self, kind: i32, metadata: &QueueMetadata) -> Result<()> {
        let levels: AckLevels = decode(&metadata.blob)?;
        let args = (
            levels.cluster_ack_levels,
            &metadata.blob.data,
            metadata.blob.encoding_type.as_str(),
            metadata.version.wrapping_add(1),
            kind,
            metadata.version,
        );
        let query = "UPDATE queue_metadata SET cluster_ack_level=?,data=?,data_encoding=?,version=? \
                     WHERE queue_type=? IF version=?";
        let result = self
            .session
            .query_unpaged(query, args)
            .await
            .map_err(driver_error)?;
        applied(result, "UpdateAckLevel", "namespace replication")
    }
}

#[async_trait]
impl Queue for CassandraQueues {
    async fn init(&self, blob: &DataBlob) -> Result<()> {
        for kind in [MAIN, DLQ] {
            let query = "INSERT INTO queue_metadata (queue_type,cluster_ack_level,data,data_encoding,version) \
                         VALUES (?,{},?,?,0) IF NOT EXISTS";
            let args = (kind, &blob.data, blob.encoding_type.as_str());
            self.session
                .query_unpaged(query, args)
                .await
                .map_err(driver_error)?;
        }
        Ok(())
    }
    async fn enqueue_message(&self, blob: &DataBlob) -> Result<()> {
        self.enqueue(MAIN, blob).await.map(|_| ())
    }
    async fn read_messages(&self, last: i64, max_count: i32) -> Result<Vec<QueueMessage>> {
        let result = self
            .session
            .query_unpaged(format!("{MESSAGES} LIMIT ?"), (MAIN, last, max_count))
            .await
            .map_err(driver_error)?;
        messages(result, MAIN)
    }
    async fn delete_messages_before(&self, id: i64) -> Result<()> {
        self.session
            .query_unpaged(
                "DELETE FROM queue WHERE queue_type=? AND message_id<?",
                (MAIN, id),
            )
            .await
            .map_err(driver_error)?;
        Ok(())
    }
    async fn update_ack_level(&self, metadata: &QueueMetadata) -> Result<()> {
        self.update_levels(MAIN, metadata).await
    }
    async fn get_ack_levels(&self) -> Result<QueueMetadata> {
        self.metadata(MAIN).await
    }
    async fn enqueue_message_to_dlq(&self, blob: &DataBlob) -> Result<i64> {
        self.enqueue(DLQ, blob).await
    }
    async fn read_messages_from_dlq(
        &self,
        first: i64,
        last: i64,
        size: i32,
        token: &[u8],
    ) -> Result<(Vec<QueueMessage>, Vec<u8>)> {
        let (result, next) = self
            .page(
                format!("{MESSAGES} AND message_id<=?"),
                vec![Int(DLQ), BigInt(first), BigInt(last)],
                size,
                token,
            )
            .await?;
        Ok((messages(result, DLQ)?, next))
    }
    async fn delete_message_from_dlq(&self, id: i64) -> Result<()> {
        self.session
            .query_unpaged(
                "DELETE FROM queue WHERE queue_type=? AND message_id=?",
                (DLQ, id),
            )
            .await
            .map_err(driver_error)?;
        Ok(())
    }
    async fn range_delete_messages_from_dlq(&self, first: i64, last: i64) -> Result<()> {
        self.session
            .query_unpaged(
                "DELETE FROM queue WHERE queue_type=? AND message_id>? AND message_id<=?",
                (DLQ, first, last),
            )
            .await
            .map_err(driver_error)?;
        Ok(())
    }
    async fn delete_unchanged_messages_from_dlq(&self, messages: &[QueueMessage]) -> Result<i64> {
        let mut count = 0;
        for message in messages {
            let query = "DELETE FROM queue WHERE queue_type=? AND message_id=? \
                         IF message_payload=? AND message_encoding=?";
            let args = (DLQ, message.id, &message.data, &message.encoding);
            let result = self
                .session
                .query_unpaged(query, args)
                .await
                .map_err(driver_error)?;
            match applied(result, "DeleteUnchangedMessages", "namespace replication") {
                Ok(()) => count += 1,
                Err(PersistenceError::ConditionFailed(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(count)
    }
    async fn update_dlq_ack_level(&self, metadata: &QueueMetadata) -> Result<()> {
        self.update_levels(DLQ, metadata).await
    }
    async fn get_dlq_ack_levels(&self) -> Result<QueueMetadata> {
        self.metadata(DLQ).await
    }
}
