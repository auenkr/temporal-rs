//! Queues of history tasks, such as the dead letter queues of history (`history_task_queue_manager.go`).
//!
//! Go does not retry, rate limit or measure these operations, so they bypass [`super::Calls`].

use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::serialization::{decode, encode};
use crate::store::QueueV2;
use crate::tasks::Category;
use crate::types::{ListQueuesResponse, PageRequest};

#[derive(Clone, Debug, PartialEq)]
pub struct QueueKey {
    pub queue_type: i32,
    pub category: Category,
    pub source_cluster: String,
    /// Only for replication tasks. Go uses the source cluster if there is no other.
    pub target_cluster: String,
}

impl QueueKey {
    pub fn queue_name(&self) -> String {
        history_task_queue_name(self.category.id, &self.source_cluster, &self.target_cluster)
    }
}

pub fn history_task_queue_name(
    category_id: i32,
    source_cluster: &str,
    target_cluster: &str,
) -> String {
    // Cluster names may contain the separator, so the hash is what tells queues apart.
    let mut hash = Sha256::new();
    hash.update(Sha256::digest(source_cluster));
    hash.update(Sha256::digest(target_cluster));
    let hash = STANDARD.encode(hash.finalize());
    format!(
        "{category_id}_{source_cluster}_{target_cluster}_{}",
        &hash[..8]
    )
}

pub fn history_task_queue_category_id(queue_name: &str) -> Result<i32> {
    let mut fields = queue_name.splitn(4, '_');
    let (Some(id), Some(_), Some(_), Some(_)) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(PersistenceError::Other(format!(
            "invalid queue name, expected 4 fields: {queue_name}"
        )));
    };
    id.parse().map_err(|e| {
        PersistenceError::Other(format!(
            "failed to parse category id from queue name: {id:?}: {e}"
        ))
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueuedHistoryTask {
    pub message_id: i64,
    pub shard_id: i32,
    /// The serialized task, whose category is that of the queue.
    pub blob: Option<DataBlob>,
}

impl QueuedHistoryTask {
    /// The serialized task, or the error with which Go's `ReadTasks` fails without one.
    pub fn task_blob(&self) -> Result<&DataBlob> {
        self.blob.as_ref().ok_or_else(|| {
            PersistenceError::Deserialization("history task from queue has nil blob".into())
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadTasksResponse {
    pub tasks: Vec<QueuedHistoryTask>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone)]
pub struct HistoryTaskQueueManager {
    queue: Arc<dyn QueueV2>,
}

impl HistoryTaskQueueManager {
    pub fn new(queue: Arc<dyn QueueV2>) -> Self {
        Self { queue }
    }

    /// Returns the ID of the message.
    pub async fn enqueue_task(
        &self,
        key: &QueueKey,
        source_shard_id: i32,
        task: DataBlob,
    ) -> Result<i64> {
        if source_shard_id <= 0 {
            return Err(PersistenceError::Other(format!(
                "shard ID must be greater than 0: shardID = {source_shard_id}"
            )));
        }
        let blob = encode(&pb::HistoryTask {
            shard_id: source_shard_id,
            blob: Some(task.into()),
        });
        self.queue
            .enqueue_message(key.queue_type, &key.queue_name(), &blob)
            .await
    }

    /// Go's `ReadRawTasks`.
    pub async fn read_tasks(&self, key: &QueueKey, page: &PageRequest) -> Result<ReadTasksResponse> {
        if page.page_size <= 0 {
            return Err(PersistenceError::Other(format!(
                "page size to read history tasks must be positive: {}",
                page.page_size
            )));
        }
        let response = self
            .queue
            .read_messages(key.queue_type, &key.queue_name(), page)
            .await?;
        let tasks = response.messages.iter().map(|message| {
            let task: pb::HistoryTask = decode(&message.data).map_err(|e| {
                PersistenceError::Deserialization(format!(
                    "failed to deserialize raw history task from task queue: {e}"
                ))
            })?;
            Ok(QueuedHistoryTask {
                message_id: message.id,
                shard_id: task.shard_id,
                blob: task.blob.map(DataBlob::try_from).transpose()?,
            })
        });
        Ok(ReadTasksResponse {
            tasks: tasks.collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    pub async fn create_queue(&self, key: &QueueKey) -> Result<()> {
        self.queue
            .create_queue(key.queue_type, &key.queue_name())
            .await
    }

    /// Returns the number of deleted tasks.
    pub async fn delete_tasks(
        &self,
        key: &QueueKey,
        inclusive_max_message_id: i64,
    ) -> Result<i64> {
        let deleted = self
            .queue
            .range_delete_messages(key.queue_type, &key.queue_name(), inclusive_max_message_id)
            .await?;
        Ok(deleted.unwrap_or(0))
    }

    pub async fn list_queues(
        &self,
        queue_type: i32,
        page: &PageRequest,
    ) -> Result<ListQueuesResponse> {
        self.queue.list_queues(queue_type, page).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_names() {
        let name = history_task_queue_name(1, "a_b", "c");
        assert!(name.starts_with("1_a_b_c_") && name.len() == 16, "{name}");
        assert_ne!(name, history_task_queue_name(1, "a", "b_c"));
        assert_eq!(history_task_queue_category_id(&name).unwrap(), 1);
        assert!(history_task_queue_category_id("1_a_b").is_err());
        assert!(history_task_queue_category_id("x_a_b_c").is_err());
    }
}
