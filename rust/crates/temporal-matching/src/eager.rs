//! Lets history start activities on the worker that completes a workflow task, if no other task has
//! to go first.

use std::collections::HashMap;
use std::sync::Arc;

use temporal_common::metrics::{Handler, defs, tags};
use temporal_common::tqid::{Partition, PartitionKind};
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    GrantEagerDispatchRequest, GrantEagerDispatchResponse, grant_eager_dispatch_request,
    grant_eager_dispatch_response,
};
use temporal_worker_versioning::deployment_data::VersioningInfo;
use temporal_worker_versioning::version;

use crate::engine::{Engine, Manager};
use crate::error::{Error, Result};
use crate::physical_queue::PhysicalQueue;
use crate::queue_key::QueueVersion;

type Item = grant_eager_dispatch_request::Item;

struct Target {
    queue: Arc<PhysicalQueue>,
    /// The default queue may have tasks for this version too.
    check_default: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Outcomes {
    granted: i64,
    backlog: i64,
    rate_limit: i64,
}

fn record(metrics: &Handler, outcome: &str, count: i64) {
    if count > 0 {
        defs::EAGER_DISPATCH_RESULTS
            .with(metrics)
            .record_with(count, &[tags::outcome(outcome)]);
    }
}

impl Engine {
    pub(crate) async fn grant_eager_dispatch(
        self: &Arc<Self>,
        request: GrantEagerDispatchRequest,
    ) -> Result<GrantEagerDispatchResponse> {
        let partition = Partition::from_partition_proto(
            &request.task_queue_partition.unwrap_or_default(),
            &request.namespace_id,
        );
        if !matches!(partition.partition_kind(), PartitionKind::Normal(_)) {
            return Err(Error::invalid_argument(
                "eager dispatch grants only support normal task queue partitions",
            ));
        }
        let (manager, _) = self.load(&partition).await?;
        let max_id_length = keys::MAX_ID_LENGTH_LIMIT.get(&self.config).get();
        let items = &request.items;
        let requested = items.iter().map(|item| i64::from(item.count.max(0))).sum();
        let metrics = &manager.metrics;
        defs::EAGER_DISPATCH_REQUESTS
            .with(metrics)
            .record(requested);
        let _counts = manager.report_counts();
        manager
            .check_counts(true)
            .inspect_err(|_| record(metrics, "error", requested))?;
        // All targets first, so that an invalid item does not use up tokens for others.
        let targets = manager
            .eager_targets(items, max_id_length)
            .await
            .inspect_err(|_| record(metrics, "error", requested))?;
        let priority = |item: &Item| {
            manager
                .config
                .clip_priority(item.priority.as_ref().map_or(0, |p| p.priority_key))
        };
        let mut backlog = batch_priorities(backlog_priority);
        let (granted, outcomes) = grant(
            items,
            priority,
            |index| {
                let target = &targets[index];
                let default = target.check_default.then(|| manager.queue());
                let queues = std::iter::once(&target.queue).chain(default);
                queues.filter_map(&mut backlog).min()
            },
            |item| {
                let queue = manager.queue();
                queue.grant_eager_tokens(item.priority.clone(), item.count)
            },
        );
        record(metrics, "granted", outcomes.granted);
        record(metrics, "backlog", outcomes.backlog);
        record(metrics, "rate_limit", outcomes.rate_limit);
        let items = granted
            .into_iter()
            .map(|granted_count| grant_eager_dispatch_response::Item { granted_count });
        Ok(GrantEagerDispatchResponse {
            items: items.collect(),
        })
    }
}

// Go snapshots even an empty backlog on first use per physical queue. Targets
// and the partition manager keep those queues alive throughout this batch.
fn batch_priorities<Q>(
    mut read: impl FnMut(&Q) -> Option<i32>,
) -> impl FnMut(&Arc<Q>) -> Option<i32> {
    let mut priorities = HashMap::new();
    move |queue| {
        *priorities
            .entry(Arc::as_ptr(queue))
            .or_insert_with(|| read(queue))
    }
}

fn backlog_priority(queue: &PhysicalQueue) -> Option<i32> {
    queue.mark_alive();
    queue.non_negligible_backlog_priority()
}

impl Manager {
    async fn eager_targets(&self, items: &[Item], max_id_length: i64) -> Result<Vec<Target>> {
        let info = self.per_type_data(|data| {
            VersioningInfo::new(data.and_then(|d| d.deployment_data.as_ref()))
        });
        let mut targets = Vec::with_capacity(items.len());
        for item in items {
            if item.count <= 0 {
                return Err(Error::invalid_argument(
                    "eager dispatch count must be greater than zero",
                ));
            }
            let mut check_default = false;
            let mut queue = QueueVersion::Unversioned;
            if let Some(v) = &item.version {
                version::validate(Some(v), max_id_length)?;
                let info = info.as_ref().map_err(Clone::clone)?;
                let is_ramping = info.is_ramping && info.ramp_percentage > 0.0;
                check_default = info.current.as_ref() == Some(v)
                    || is_ramping && info.ramping.as_ref() == Some(v);
                queue = QueueVersion::deployment(&v.deployment_name, &v.build_id);
            }
            // Only the queues whose backlog is read stay alive, as `backlog_priority` marks them.
            targets.push(Target {
                queue: self.physical_unmarked(queue).await?,
                check_default,
            });
        }
        Ok(targets)
    }
}

/// Decides for the items with the highest priority first, as they share the rate limit. A lower
/// number is a higher priority. The result has the order of the items.
fn grant(
    items: &[Item],
    priority: impl Fn(&Item) -> i32,
    mut backlog_priority: impl FnMut(usize) -> Option<i32>,
    mut take_tokens: impl FnMut(&Item) -> i32,
) -> (Vec<i32>, Outcomes) {
    let mut granted = vec![0; items.len()];
    let mut outcomes = Outcomes::default();
    let mut order: Vec<_> = (0..items.len()).collect();
    order.sort_by_key(|&index| priority(&items[index]));
    for index in order {
        let item = &items[index];
        if backlog_priority(index).is_none_or(|backlog| backlog > priority(item)) {
            granted[index] = take_tokens(item);
            outcomes.granted += i64::from(granted[index]);
            outcomes.rate_limit += i64::from(item.count - granted[index]);
        } else {
            outcomes.backlog += i64::from(item.count);
        }
    }
    (granted, outcomes)
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::common::v1::Priority;

    use super::*;

    fn item(priority_key: i32, count: i32) -> Item {
        Item {
            count,
            priority: Some(Priority {
                priority_key,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn key(item: &Item) -> i32 {
        item.priority.as_ref().unwrap().priority_key
    }

    #[test]
    fn eager_batch_reads_each_physical_queue_once() {
        use std::sync::atomic::{AtomicI32, Ordering};

        let first = Arc::new(AtomicI32::new(0));
        let alias = first.clone();
        let second = Arc::new(AtomicI32::new(2));
        let priority = |queue: &AtomicI32| {
            let key = queue.load(Ordering::Relaxed);
            (key != 0).then_some(key)
        };
        let mut read = batch_priorities(priority);
        assert_eq!(read(&first), None);
        first.store(1, Ordering::Relaxed);
        assert_eq!(read(&alias), None);
        assert_eq!(read(&second), Some(2));
        second.store(0, Ordering::Relaxed);
        assert_eq!(read(&second), Some(2));
        let mut next = batch_priorities(priority);
        assert_eq!(next(&first), Some(1));
        assert_eq!(next(&second), None);
    }

    #[test]
    fn higher_priorities_take_tokens_first() {
        let items = [item(3, 2), item(1, 2), item(3, 1)];
        let mut tokens = 3;
        let take = |item: &Item| {
            let taken = item.count.min(tokens);
            tokens -= taken;
            taken
        };
        let (granted, outcomes) = grant(&items, key, |_| None, take);
        assert_eq!(granted, [1, 2, 0]);
        let expected = Outcomes {
            granted: 3,
            backlog: 0,
            rate_limit: 2,
        };
        assert_eq!(outcomes, expected);
    }

    #[test]
    fn backlog_of_the_same_priority_goes_first() {
        let items = [item(1, 1), item(2, 1), item(3, 1)];
        let (granted, outcomes) = grant(&items, key, |_| Some(2), |item| item.count);
        assert_eq!(granted, [1, 0, 0]);
        assert_eq!(outcomes.backlog, 2);
    }
}
