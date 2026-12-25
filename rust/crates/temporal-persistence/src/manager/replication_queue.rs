//! `go/common/persistence/namespace_replication_queue.go`.

use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_common::metrics::{GaugeDef, Handler, defs, tags};
use temporal_proto::temporal::server::api::persistence::v1::QueueMetadata;
use temporal_proto::temporal::server::api::replication::v1::ReplicationTask;

use super::{Call, Calls};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::serialization::{Stored, decode, encode_queue_metadata};
use crate::store::Queue;
use crate::time;
use crate::types::{self, EMPTY_QUEUE_MESSAGE_ID, QueueMessage};

/// The key of the ack level of the dead letter queue.
const DLQ_CLUSTER: &str = "namespaceReplication";

/// A task in the dead letter queue, with the row that it was read from.
#[derive(Clone, Debug)]
pub struct DeadLetter {
    pub task: Stored<ReplicationTask>,
    row: QueueMessage,
}

/// Namespace changes for other clusters, and changes from them that could not be applied.
#[derive(Clone)]
pub struct NamespaceReplicationQueue {
    queue: Arc<dyn Queue>,
    calls: Calls,
    metrics: Handler,
}

impl NamespaceReplicationQueue {
    /// Creates the queue in the store if necessary. `calls` should have
    /// [`RetryPolicy::NAMESPACE_QUEUE`](super::RetryPolicy::NAMESPACE_QUEUE).
    pub async fn new(queue: Arc<dyn Queue>, calls: Calls, metrics: Handler) -> Result<Self> {
        let blob = encode_queue_metadata(&QueueMetadata::default())?;
        calls.run(Call::new("Init"), || queue.init(&blob)).await?;
        Ok(Self {
            queue,
            calls,
            metrics,
        })
    }

    #[expect(clippy::cast_precision_loss, reason = "metrics are floats, as in Go")]
    fn gauge(&self, metric: GaugeDef, message_id: i64) {
        metric.with(&self.metrics).record_with(
            message_id as f64,
            &[tags::operation("NamespaceReplicationQueue")],
        );
    }

    /// Sets the visibility time if there is none.
    pub async fn publish(&self, task: &mut Stored<ReplicationTask>) -> Result<()> {
        task.visibility_time
            .get_or_insert_with(|| time::to_proto(time::now()));
        let blob = task.to_blob()?;
        self.calls
            .run(Call::new("EnqueueMessage"), || {
                self.queue.enqueue_message(&blob)
            })
            .await
    }

    /// Returns the tasks after a message, and the ID of the last one.
    pub async fn get_replication_messages(
        &self,
        last_message_id: i64,
        max_count: i32,
    ) -> Result<(Vec<Stored<ReplicationTask>>, i64)> {
        let messages = self
            .calls
            .run(Call::new("ReadMessages"), || {
                self.queue.read_messages(last_message_id, max_count)
            })
            .await?;
        let last = messages.last().map_or(last_message_id, |m| m.id);
        Ok((replication_tasks(messages, "task")?, last))
    }

    /// Ignores IDs that are not higher than the stored one.
    pub async fn update_ack_level(
        &self,
        last_processed_message_id: i64,
        cluster_name: &str,
    ) -> Result<()> {
        self.calls
            .run(Call::new("UpdateAckLevel"), || async {
                let stored = self.queue.get_ack_levels().await?;
                match advance(stored, cluster_name, last_processed_message_id)? {
                    Some(new) => self.queue.update_ack_level(&new).await,
                    None => Ok(()),
                }
            })
            .await
    }

    /// The last processed message ID by cluster.
    pub async fn get_ack_levels(&self) -> Result<BTreeMap<String, i64>> {
        let metadata = self
            .calls
            .run(Call::new("GetAckLevels"), || self.queue.get_ack_levels())
            .await?;
        Ok(ack_levels(&metadata.blob)?.cluster_ack_levels)
    }

    pub async fn delete_messages_before(&self, exclusive_message_id: i64) -> Result<()> {
        self.calls
            .run(Call::new("DeleteMessagesBefore"), || {
                self.queue.delete_messages_before(exclusive_message_id)
            })
            .await?;
        self.gauge(
            defs::NAMESPACE_REPLICATION_TASK_ACK_LEVEL_GAUGE,
            exclusive_message_id,
        );
        Ok(())
    }

    /// Returns the ID of the message. After an error other than of serialization, the message may
    /// have been written nevertheless.
    ///
    /// Go returns 1 for the first message, whose ID is 0, and tells the ID through a
    /// `NamespaceReplicationDLQWriteObservation` in the context.
    pub async fn publish_to_dlq(&self, task: &Stored<ReplicationTask>) -> Result<i64> {
        let blob = task.to_blob()?;
        let id = self
            .calls
            .run(Call::new("EnqueueMessageToDLQ"), || {
                self.queue.enqueue_message_to_dlq(&blob)
            })
            .await?;
        self.gauge(defs::NAMESPACE_REPLICATION_DLQ_MAX_LEVEL_GAUGE, id);
        Ok(id)
    }

    /// Tasks with IDs in `(first, last]`, and the next page token.
    pub async fn get_messages_from_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: i32,
        page_token: &[u8],
    ) -> Result<(Vec<Stored<ReplicationTask>>, Vec<u8>)> {
        let (messages, token) = self
            .read_dlq(first_message_id, last_message_id, page_size, page_token)
            .await?;
        Ok((replication_tasks(messages, "dlq task")?, token))
    }

    /// Like [`get_messages_from_dlq`](Self::get_messages_from_dlq), for
    /// [`delete_dead_letters`](Self::delete_dead_letters).
    pub async fn get_dead_letters(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: i32,
        page_token: &[u8],
    ) -> Result<(Vec<DeadLetter>, Vec<u8>)> {
        let (rows, token) = self
            .read_dlq(first_message_id, last_message_id, page_size, page_token)
            .await?;
        let tasks = replication_tasks(rows.clone(), "dlq task")?;
        let letters = tasks.into_iter().zip(rows);
        let letters = letters.map(|(task, row)| DeadLetter { task, row });
        Ok((letters.collect(), token))
    }

    /// Tasks that Go and Rust neither show nor merge, because their IDs are not above the stored ack
    /// level, and the next page token. For recovery by an operator: nothing calls it by default, and
    /// it changes nothing. They were not necessarily applied, as the IDs of an empty queue start again
    /// below the ack level.
    pub async fn get_hidden_messages_from_dlq(
        &self,
        page_size: i32,
        page_token: &[u8],
    ) -> Result<(Vec<Stored<ReplicationTask>>, Vec<u8>)> {
        let ack_level = self.get_dlq_ack_level().await?;
        self.get_messages_from_dlq(EMPTY_QUEUE_MESSAGE_ID, ack_level, page_size, page_token)
            .await
    }

    async fn read_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: i32,
        page_token: &[u8],
    ) -> Result<(Vec<QueueMessage>, Vec<u8>)> {
        self.calls
            .run(Call::new("ReadMessagesFromDLQ"), || {
                self.queue.read_messages_from_dlq(
                    first_message_id,
                    last_message_id,
                    page_size,
                    page_token,
                )
            })
            .await
    }

    /// Ignores IDs that are not higher than the stored one.
    pub async fn update_dlq_ack_level(&self, last_processed_message_id: i64) -> Result<()> {
        self.calls
            .run(Call::new("UpdateDLQAckLevel"), || async {
                let stored = self.queue.get_dlq_ack_levels().await?;
                match advance(stored, DLQ_CLUSTER, last_processed_message_id)? {
                    Some(new) => self.queue.update_dlq_ack_level(&new).await,
                    None => Ok(()),
                }
            })
            .await
    }

    /// -1 if nothing was processed yet.
    pub async fn get_dlq_ack_level(&self) -> Result<i64> {
        let metadata = self
            .calls
            .run(Call::new("GetDLQAckLevels"), || {
                self.queue.get_dlq_ack_levels()
            })
            .await?;
        let levels = ack_levels(&metadata.blob)?.cluster_ack_levels;
        Ok(levels
            .get(DLQ_CLUSTER)
            .copied()
            .unwrap_or(EMPTY_QUEUE_MESSAGE_ID))
    }

    /// Deletes IDs in `(first, last]`.
    pub async fn range_delete_messages_from_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
    ) -> Result<()> {
        self.calls
            .run(Call::new("RangeDeleteMessagesFromDLQ"), || {
                self.queue
                    .range_delete_messages_from_dlq(first_message_id, last_message_id)
            })
            .await
    }

    /// Deletes tasks unless another one has taken their ID since they were read. Returns how many.
    /// A repeated task with the same content cannot be told apart, so it is deleted too.
    pub async fn delete_dead_letters(&self, letters: &[DeadLetter]) -> Result<i64> {
        let rows: Vec<_> = letters.iter().map(|letter| letter.row.clone()).collect();
        self.calls
            .run(Call::new("DeleteUnchangedMessagesFromDLQ"), || {
                self.queue.delete_unchanged_messages_from_dlq(&rows)
            })
            .await
    }

    pub async fn delete_message_from_dlq(&self, message_id: i64) -> Result<()> {
        self.calls
            .run(Call::new("DeleteMessageFromDLQ"), || {
                self.queue.delete_message_from_dlq(message_id)
            })
            .await
    }
}

/// Go writes this metadata as JSON, which does not decode if it has unknown fields.
fn ack_levels(blob: &DataBlob) -> Result<QueueMetadata> {
    decode(blob)
}

/// The metadata with a higher ack level, or `None` if the stored one is not lower.
fn advance(
    stored: types::QueueMetadata,
    cluster: &str,
    message_id: i64,
) -> Result<Option<types::QueueMetadata>> {
    let mut levels = ack_levels(&stored.blob)?;
    if levels
        .cluster_ack_levels
        .get(cluster)
        .is_some_and(|stored| *stored >= message_id)
    {
        return Ok(None);
    }
    levels
        .cluster_ack_levels
        .insert(cluster.to_owned(), message_id);
    Ok(Some(types::QueueMetadata {
        blob: encode_queue_metadata(&levels)?,
        version: stored.version,
    }))
}

fn replication_tasks(
    messages: Vec<QueueMessage>,
    what: &str,
) -> Result<Vec<Stored<ReplicationTask>>> {
    messages
        .into_iter()
        .map(|message| {
            let blob = DataBlob::from_row(message.data, &message.encoding);
            let mut task: Stored<ReplicationTask> = Stored::from_blob(&blob).map_err(|e| {
                PersistenceError::Deserialization(format!("failed to decode {what}: {e}"))
            })?;
            task.source_task_id = message.id;
            Ok(task)
        })
        .collect()
}
