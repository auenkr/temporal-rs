//! Persisted queue paging and submission (reader.go, queue_scheduled.go).

use async_trait::async_trait;
use std::sync::Arc;
use temporal_persistence::types::GetHistoryTasksRequest;

use super::{Page, Range, Scope, Slice, SliceContext, TaskSource};
use crate::error::Result;
use crate::shard::ShardContext;
use crate::tasks::{Category, CategoryType, Key, serialization};
use crate::time::{Duration, add};

pub struct ShardTaskSource {
    pub shard: Arc<dyn ShardContext>,
    pub category: Category,
    pub batch_size: i32,
}

fn bounds(category: Category, range: Range) -> Range {
    match category.category_type {
        CategoryType::Immediate => range,
        CategoryType::Scheduled => Range::new(
            Key::new(range.min.fire_time, 0),
            Key::new(add(range.max.fire_time, Duration::MILLISECOND), 0),
        ),
    }
}

#[async_trait]
impl TaskSource for ShardTaskSource {
    async fn page(&self, range: Range, token: Vec<u8>) -> Result<Page> {
        let query = bounds(self.category, range);
        let response = self
            .shard
            .get_history_tasks(GetHistoryTasksRequest {
                shard_id: self.shard.shard_id(),
                task_category: self.category,
                inclusive_min_task_key: query.min,
                exclusive_max_task_key: query.max,
                batch_size: self.batch_size,
                next_page_token: token,
            })
            .await?;
        let mut page = Page {
            tasks: Vec::new(),
            next_token: response.next_page_token,
        };
        for row in response.tasks {
            let task = serialization::deserialize(self.category, &row.blob)?;
            if task.key() >= range.max {
                page.next_token.clear();
                break;
            }
            if range.contains(task.key()) {
                page.tasks.push(task);
            }
        }
        Ok(page)
    }
}

/// All mutations, including checkpointing, run on the owning queue's task.
pub struct Reader {
    id: i64,
    context: Arc<SliceContext>,
    slices: Vec<Slice>,
}

impl Reader {
    pub fn new(id: i64, context: Arc<SliceContext>, scopes: Vec<Scope>) -> Self {
        let slices = scopes
            .into_iter()
            .map(|s| Slice::new(context.clone(), s))
            .collect();
        let reader = Self {
            id,
            context,
            slices,
        };
        reader.report();
        reader
    }

    fn report(&self) {
        self.context
            .monitor
            .set_reader_slices(self.id, self.slices.len());
    }

    pub fn append(&mut self, scope: Scope) {
        self.slices.push(Slice::new(self.context.clone(), scope));
        self.report();
    }

    /// Puts the range in its place and merges slices that overlap or touch.
    pub fn merge(&mut self, scope: Scope) {
        let min = scope.range.min;
        let position = self
            .slices
            .iter()
            .position(|s| s.scope().range.min >= min)
            .unwrap_or(self.slices.len());
        let incoming = Slice::new(self.context.clone(), scope);
        self.slices.insert(position, incoming);
        let mut merged: Vec<Slice> = Vec::with_capacity(self.slices.len());
        for slice in std::mem::take(&mut self.slices) {
            if slice.scope().is_empty() {
                slice.unregister();
                continue;
            }
            match merged.pop() {
                Some(last) if last.can_merge_with(&slice) => {
                    merged.extend(last.merge_with(slice));
                }
                last => {
                    merged.extend(last);
                    merged.push(slice);
                }
            }
        }
        self.slices = merged;
        self.report();
    }

    pub fn is_empty(&self) -> bool {
        self.slices.is_empty()
    }

    /// Whether there may be tasks that are not loaded.
    pub fn more_tasks(&self) -> bool {
        self.slices.iter().any(Slice::more_tasks)
    }

    pub fn scopes(&self) -> Vec<Scope> {
        self.slices.iter().map(|s| s.scope().clone()).collect()
    }

    pub fn shrink(&mut self) -> usize {
        let mut completed = 0;
        self.slices.retain_mut(|slice| {
            completed += slice.shrink_scope();
            if slice.scope().is_empty() {
                slice.unregister();
                false
            } else {
                true
            }
        });
        self.report();
        completed
    }

    /// Returns whether another batch can be loaded without waiting for a notification.
    pub async fn read(
        &mut self,
        batch_size: usize,
        max_pending: i64,
        mut submit: impl FnMut(Arc<dyn super::Executable>),
    ) -> Result<bool> {
        if self.context.monitor.total_pending_tasks() >= max_pending {
            return Ok(false);
        }
        let Some(slice) = self.slices.iter_mut().find(|s| s.more_tasks()) else {
            return Ok(false);
        };
        let tasks = slice.select_tasks(self.id, batch_size).await?;
        let last = tasks.last().map(|task| task.task().key());
        for task in tasks {
            submit(task);
        }
        if let Some(key) = last {
            self.context
                .monitor
                .set_reader_watermark(self.id, key, slice.more_tasks());
        }
        Ok(self.more_tasks())
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        for slice in &mut self.slices {
            slice.clear();
            slice.unregister();
        }
        self.context.monitor.remove_reader(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queues::testing::{Pages, context, namespace_task, range};
    use crate::tasks::{TaskState, predicates::Predicate};
    use crate::time::EPOCH;

    #[tokio::test]
    async fn pending_limit_ack_checkpoint_and_shutdown() {
        let source = Pages::new([Ok(Page {
            tasks: vec![namespace_task("a", 2), namespace_task("a", 3)],
            next_token: vec![],
        })]);
        let ctx = Arc::new(context(source));
        let mut reader = Reader::new(
            7,
            ctx.clone(),
            vec![Scope::new(range(1, 5), Predicate::Universal)],
        );
        let mut tasks = Vec::new();
        assert!(reader.read(1, 1, |t| tasks.push(t)).await.unwrap());
        assert!(!reader.read(1, 1, |_| panic!()).await.unwrap());
        assert_eq!(reader.shrink(), 0);
        assert_eq!(reader.scopes()[0].range, range(2, 5));
        tasks[0].ack();
        assert_eq!(reader.shrink(), 1);
        assert_eq!(reader.scopes()[0].range, range(3, 5));
        assert!(!reader.read(2, 1, |t| tasks.push(t)).await.unwrap());
        drop(reader);
        assert_eq!(tasks[1].state(), TaskState::Cancelled);
        assert_eq!(ctx.monitor.total_pending_tasks(), 0);
    }

    #[test]
    fn scheduled_query_includes_both_boundary_milliseconds() {
        let range = Range::new(Key::new(EPOCH, 5), Key::new(EPOCH, 9));
        assert_eq!(bounds(Category::TRANSFER, range), range);
        assert_eq!(
            bounds(Category::TIMER, range),
            Range::new(Key::MIN, Key::new(add(EPOCH, Duration::MILLISECOND), 0))
        );
    }

    #[test]
    fn checkpoint_acknowledgements_match_go() {
        use crate::queues::convert::{QueueState, is_task_acked, to_proto};
        let reader = |min, max| vec![Scope::new(range(min, max), Predicate::Universal)];
        let state = QueueState {
            reader_scopes: [(0, reader(2, 4)), (7, reader(6, 7))].into(),
            exclusive_reader_high_watermark: Key::immediate(9),
        };
        for compact in [false, true] {
            let saved = to_proto(&state, compact);
            for line in include_str!("../../../../../evals/internal/historyqueues/ack.txt").lines()
            {
                let (id, expected) = line.split_once(' ').unwrap();
                let task = namespace_task("a", id.parse().unwrap());
                assert_eq!(
                    is_task_acked(&task, &saved).unwrap(),
                    expected.parse::<bool>().unwrap()
                );
            }
        }
    }
}
