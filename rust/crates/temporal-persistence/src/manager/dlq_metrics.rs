//! `go/common/persistence/dlq_metrics_emitter.go`.

use std::collections::BTreeMap;
use std::time::Duration;

use temporal_common::metrics::{Handler, defs, tags};
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use super::HistoryTaskQueueManager;
use super::history_task_queue::history_task_queue_category_id;
use crate::error::Result;
use crate::tasks::Category;
use crate::types::{PageRequest, QUEUE_V2_TYPE_HISTORY_DLQ, QueueInfo};

const INTERVAL: Duration = Duration::from_secs(3 * 60 * 60);

/// Emits the number of messages in the dead letter queues of history, by task category.
pub struct DlqMetricsEmitter {
    pub queues: HistoryTaskQueueManager,
    pub metrics: Handler,
    /// All categories of the history service.
    pub categories: Vec<Category>,
    /// Whether this host owns shard 1. One host is enough to emit the metric, and this selects it:
    /// Go looks up the key `"1"` in the ring of the history service.
    pub is_selected: Box<dyn Fn() -> bool + Send + Sync>,
}

impl DlqMetricsEmitter {
    /// Runs until it is dropped.
    pub async fn run(&self) {
        let mut ticks = interval_at(Instant::now() + INTERVAL, INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            self.emit().await;
        }
    }

    async fn emit(&self) {
        // A host that is not selected any more has to clear its gauges.
        let mut counts: BTreeMap<Category, i64> = self.categories.iter().map(|c| (*c, 0)).collect();
        if (self.is_selected)() {
            let queues = match self.list().await {
                Ok(queues) => queues,
                Err(e) => {
                    tracing::error!(error = %e, "Failed to list DLQs to emit metrics");
                    return;
                }
            };
            for queue in queues {
                let id = match history_task_queue_category_id(&queue.queue_name) {
                    Ok(id) => id,
                    Err(e) => {
                        tracing::error!(error = %e, "Failed to process DLQ queue name");
                        continue;
                    }
                };
                match counts.iter_mut().find(|(category, _)| category.id == id) {
                    Some((_, count)) => *count += queue.message_count,
                    None => tracing::error!(category_id = id, "Failed to find category from ID"),
                }
            }
        }
        for (category, count) in counts {
            #[expect(clippy::cast_precision_loss, reason = "metrics are floats, as in Go")]
            defs::DLQ_MESSAGE_COUNT
                .with(&self.metrics)
                .record_with(count as f64, &[tags::task_category(category.name)]);
        }
    }

    async fn list(&self) -> Result<Vec<QueueInfo>> {
        let mut queues = Vec::new();
        let mut page = PageRequest {
            page_size: 100,
            next_page_token: Vec::new(),
        };
        loop {
            let response = self
                .queues
                .list_queues(QUEUE_V2_TYPE_HISTORY_DLQ, &page)
                .await?;
            queues.extend(response.queues);
            page.next_page_token = response.next_page_token;
            if page.next_page_token.is_empty() {
                return Ok(queues);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use temporal_common::metrics::{Capture, RecordedValue};

    use super::super::history_task_queue::history_task_queue_name;
    use super::*;
    use crate::blob::DataBlob;
    use crate::store::QueueV2;
    use crate::types::{ListQueuesResponse, ReadMessagesResponse};

    /// Lists one queue per page.
    struct Queues(Vec<QueueInfo>);

    #[async_trait]
    impl QueueV2 for Queues {
        async fn enqueue_message(&self, _: i32, _: &str, _: &DataBlob) -> Result<i64> {
            unreachable!()
        }
        async fn read_messages(
            &self,
            _: i32,
            _: &str,
            _: &PageRequest,
        ) -> Result<ReadMessagesResponse> {
            unreachable!()
        }
        async fn create_queue(&self, _: i32, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn range_delete_messages(&self, _: i32, _: &str, _: i64) -> Result<Option<i64>> {
            unreachable!()
        }
        async fn list_queues(
            &self,
            queue_type: i32,
            page: &PageRequest,
        ) -> Result<ListQueuesResponse> {
            assert_eq!(queue_type, QUEUE_V2_TYPE_HISTORY_DLQ);
            let index = page.next_page_token.len();
            let more = index + 1 < self.0.len();
            Ok(ListQueuesResponse {
                queues: vec![self.0[index].clone()],
                next_page_token: vec![0; if more { index + 1 } else { 0 }],
            })
        }
    }

    async fn emitted(is_selected: bool) -> Vec<(String, RecordedValue)> {
        let queue = |queue_name: String, message_count| QueueInfo {
            queue_name,
            message_count,
            last_message_id: 0,
        };
        let queues = Queues(vec![
            queue(history_task_queue_name(1, "a", "b"), 2),
            queue("invalid".into(), 100),
            queue(history_task_queue_name(99, "a", "b"), 100),
            queue(history_task_queue_name(1, "c", "b"), 3),
        ]);
        let metrics = Arc::new(Capture::default());
        let emitter = DlqMetricsEmitter {
            queues: HistoryTaskQueueManager::new(Arc::new(queues)),
            metrics: metrics.handler(),
            categories: vec![Category::TIMER, Category::TRANSFER],
            is_selected: Box::new(move || is_selected),
        };
        emitter.emit().await;
        let recordings = metrics.named("dlq_message_count").into_iter();
        recordings
            .map(|r| (r.tags["task_category"].clone(), r.value))
            .collect()
    }

    #[tokio::test]
    async fn one_host_counts_messages_by_category() {
        let gauges = |transfer| {
            vec![
                ("transfer".to_owned(), RecordedValue::Gauge(transfer)),
                ("timer".to_owned(), RecordedValue::Gauge(0.0)),
            ]
        };
        assert_eq!(emitted(true).await, gauges(5.0));
        assert_eq!(emitted(false).await, gauges(0.0));
    }
}
