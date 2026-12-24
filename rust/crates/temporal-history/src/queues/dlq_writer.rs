//! Writes tasks to the dead letter queue (`dlq_writer.go`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use temporal_common::metrics::defs::names::{
    ACTIVE_NAMESPACE_STATE_TAG_VALUE, PASSIVE_NAMESPACE_STATE_TAG_VALUE,
};
use temporal_common::metrics::{Handler, defs, tags};
use temporal_namespace::{Lookup, Registry};
use temporal_persistence::manager::HistoryTaskQueueManager;
use temporal_persistence::manager::history_task_queue::QueueKey;
use temporal_persistence::types::QUEUE_V2_TYPE_HISTORY_DLQ;
use temporal_persistence::{DataBlob, PersistenceError, tasks as stored};

use super::TaskError;
use super::task_type::{TaskNames, archetype_tag, task_type_name};
use crate::tasks::serialization::serialize;
use crate::tasks::{Category, CategoryType, Task};

pub struct DlqWriter {
    queues: HistoryTaskQueueManager,
    namespaces: Arc<Registry>,
    names: Arc<dyn TaskNames>,
    metrics: Handler,
    /// By queue name. The shards of this process write one after the other, because concurrent
    /// writes to a queue conflict in the database.
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

fn stored_category(category: Category) -> stored::Category {
    let category_type = match category.category_type() {
        CategoryType::Immediate => stored::CategoryType::Immediate,
        CategoryType::Scheduled => stored::CategoryType::Scheduled,
    };
    stored::Category::new(category.id(), category_type, category.name())
}

impl DlqWriter {
    pub fn new(
        queues: HistoryTaskQueueManager,
        namespaces: Arc<Registry>,
        names: Arc<dyn TaskNames>,
        metrics: Handler,
    ) -> Self {
        Self {
            queues,
            namespaces,
            names,
            metrics,
            locks: Mutex::default(),
        }
    }

    fn lock(&self, queue: String) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        locks.entry(queue).or_default().clone()
    }

    /// Creates the queue if it does not exist. `active` is whether the last attempt ran as in the
    /// active cluster of the namespace.
    pub async fn write(
        &self,
        source_cluster: &str,
        target_cluster: &str,
        source_shard: i32,
        task: &Task,
        active: bool,
    ) -> Result<(), TaskError> {
        let category = task.category();
        let key = QueueKey {
            queue_type: QUEUE_V2_TYPE_HISTORY_DLQ,
            category: stored_category(category),
            source_cluster: source_cluster.into(),
            target_cluster: target_cluster.into(),
        };
        match self.queues.create_queue(&key).await {
            Ok(()) | Err(PersistenceError::QueueAlreadyExists(_)) => {}
            Err(err) => {
                return Err(TaskError::DeadLetter(format!(
                    "failed to create DLQ: {err}"
                )));
            }
        }
        let failed = |err: &dyn std::fmt::Display| {
            TaskError::DeadLetter(format!("failed to send task to DLQ: {err}"))
        };
        let blob = serialize(task).map_err(|e| failed(&e))?;
        let blob = DataBlob::try_from(blob).map_err(|e| failed(&e))?;
        let message_id = {
            let lock = self.lock(key.queue_name());
            let _guard = lock.lock().await;
            let result = self.queues.enqueue_task(&key, source_shard, blob).await;
            result.map_err(|e| failed(&e))?
        };

        let namespace_id = &task.workflow_key.namespace_id;
        let namespace = self.namespaces.cached(Lookup::Id(namespace_id));
        let task_type = task_type_name(task, active, &*self.names);
        defs::DLQ_WRITES.with(&self.metrics).record_with(
            1,
            &[
                tags::task_category(category.name()),
                tags::namespace_state(if active {
                    ACTIVE_NAMESPACE_STATE_TAG_VALUE
                } else {
                    PASSIVE_NAMESPACE_STATE_TAG_VALUE
                }),
                namespace
                    .as_ref()
                    .map_or_else(tags::namespace_unknown, |n| tags::namespace(n.name())),
                tags::task_type(&task_type),
                tags::operation(&task_type),
                archetype_tag(task, &*self.names),
            ],
        );
        tracing::warn!(
            "dlq-message-id" = message_id,
            "source-cluster" = source_cluster,
            "target-cluster" = target_cluster,
            "queue-task-type" = ?task.task_type(),
            "task-category" = category.name(),
            "wf-namespace-id" = %namespace_id,
            "Task enqueued to DLQ"
        );
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use temporal_common::metrics::Capture;
    use temporal_persistence::store::QueueV2;
    use temporal_persistence::types::{ListQueuesResponse, PageRequest, ReadMessagesResponse};
    use temporal_persistence::Result;

    use super::*;
    use crate::queues::testing::{namespace_task, namespaces, outbound_task};

    /// Fails if two writes to a queue overlap.
    #[derive(Default)]
    pub struct Queues {
        /// By queue name.
        messages: Mutex<BTreeMap<String, Vec<DataBlob>>>,
        writing: Mutex<HashMap<String, Arc<AtomicUsize>>>,
        pub error: Mutex<Option<PersistenceError>>,
    }

    impl Queues {
        pub fn count(&self) -> usize {
            self.messages.lock().unwrap().values().map(Vec::len).sum()
        }

        fn queues(&self) -> usize {
            self.messages.lock().unwrap().len()
        }
    }

    #[async_trait]
    impl QueueV2 for Queues {
        async fn enqueue_message(&self, _: i32, queue: &str, blob: &DataBlob) -> Result<i64> {
            if let Some(err) = self.error.lock().unwrap().clone() {
                return Err(err);
            }
            let writing = {
                let mut writing = self.writing.lock().unwrap();
                writing.entry(queue.into()).or_default().clone()
            };
            assert_eq!(writing.fetch_add(1, Ordering::SeqCst), 0);
            tokio::task::yield_now().await;
            writing.fetch_sub(1, Ordering::SeqCst);
            let mut messages = self.messages.lock().unwrap();
            let queue = messages.get_mut(queue).expect("the queue exists");
            queue.push(blob.clone());
            Ok(queue.len() as i64 - 1)
        }

        async fn read_messages(
            &self,
            _: i32,
            _: &str,
            _: &PageRequest,
        ) -> Result<ReadMessagesResponse> {
            unimplemented!()
        }

        async fn create_queue(&self, _: i32, queue: &str) -> Result<()> {
            let mut messages = self.messages.lock().unwrap();
            if messages.contains_key(queue) {
                return Err(PersistenceError::QueueAlreadyExists(queue.into()));
            }
            messages.insert(queue.into(), Vec::new());
            Ok(())
        }

        async fn range_delete_messages(&self, _: i32, _: &str, _: i64) -> Result<Option<i64>> {
            unimplemented!()
        }

        async fn list_queues(&self, _: i32, _: &PageRequest) -> Result<ListQueuesResponse> {
            unimplemented!()
        }
    }

    pub async fn writer(queues: Arc<Queues>, metrics: Handler) -> DlqWriter {
        let queues = HistoryTaskQueueManager::new(queues);
        DlqWriter::new(queues, namespaces().await, Arc::new(()), metrics)
    }

    #[tokio::test]
    async fn records_the_namespace() {
        let capture = Arc::new(Capture::default());
        let queues = Arc::new(Queues::default());
        let writer = writer(queues.clone(), capture.handler()).await;
        for (namespace, tag, active) in [
            ("active", "active", true),
            ("missing", "_unknown_", false),
        ] {
            let task = namespace_task(namespace, 1);
            writer.write("a", "b", 13, &task, active).await.unwrap();
            let recordings = capture.named(defs::DLQ_WRITES.name());
            let tags = &recordings.last().unwrap().tags;
            assert_eq!(tags["namespace"], tag);
            let state = if active { "active" } else { "passive" };
            assert_eq!(tags["namespace_state"], state);
            assert_eq!(tags["task_category"], "visibility");
            assert_eq!(tags["task_type"], "VisibilityTaskUpsertExecution");
            assert_eq!(tags["operation"], "VisibilityTaskUpsertExecution");
            assert_eq!(tags["archetype"], "workflow.workflow");
        }
        assert_eq!((queues.queues(), queues.count()), (1, 2));
    }

    #[tokio::test]
    async fn names_the_failed_step() {
        let queues = Arc::new(Queues::default());
        *queues.error.lock().unwrap() = Some(PersistenceError::Unavailable("down".into()));
        let writer = writer(queues, Handler::noop()).await;
        let task = namespace_task("active", 1);
        let err = writer.write("a", "a", 1, &task, true).await.unwrap_err();
        assert_eq!(err.to_string(), "failed to send task to DLQ: down");
    }

    #[tokio::test]
    async fn one_write_to_a_queue_at_a_time() {
        let queues = Arc::new(Queues::default());
        let writer = Arc::new(writer(queues.clone(), Handler::noop()).await);
        let mut writes = tokio::task::JoinSet::new();
        for i in 0..50 {
            let writer = writer.clone();
            writes.spawn(async move {
                let task = if i % 2 == 0 {
                    namespace_task("active", i)
                } else {
                    outbound_task("group", "active", "destination", i)
                };
                writer.write("a", "a", 1, &task, true).await
            });
        }
        for result in writes.join_all().await {
            result.unwrap();
        }
        assert_eq!((queues.queues(), queues.count()), (2, 50));
    }
}
