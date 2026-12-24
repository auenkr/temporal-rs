//! Spreads tasks and polls over the partitions of a task queue.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use temporal_common::tqid::{Partition, TaskQueue};
use temporal_dynamicconfig::{self as dynamicconfig, Property};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;

use super::{compact8, counts::PartitionCounts};
use crate::NamespaceNames;

/// The number of partitions to poll when the name of the namespace is not known.
const DEFAULT_PARTITIONS: i64 = 4;
/// Added to each backlog, so that partitions without one get polls as well.
const READ_WEIGHT_FLOOR: i64 = compact8::decode(1);
/// The root partition gets at least this share of the tasks, because it estimates the total from them.
const ROOT_PROBABILITY_FLOOR: f64 = 0.01;

pub(super) type PartitionNumber = Property<i64, dynamicconfig::TaskQueue>;

pub(super) struct LoadBalancer {
    pub namespace_names: NamespaceNames,
    pub read_partitions: PartitionNumber,
    pub write_partitions: PartitionNumber,
    pub polls: Mutex<HashMap<TaskQueue, Arc<Polls>>>,
}

/// The number of current polls of each partition of a task queue.
#[derive(Default)]
pub(super) struct Polls(Mutex<Vec<u32>>);

/// A poll in progress.
pub(super) struct Poll {
    pub partition: i64,
    polls: Arc<Polls>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl LoadBalancer {
    /// Chooses the partition for a task. The number is an estimate of how many tasks are added to all
    /// partitions for each one that the root gets; it is zero for other partitions.
    pub fn pick_write(&self, queue: &TaskQueue, counts: &PartitionCounts) -> (Partition, i64) {
        let partitions = if counts.is_valid() {
            counts.write.into()
        } else {
            match self.configured(&self.write_partitions, queue) {
                Some(partitions) => partitions,
                None => return (queue.root_partition(), 1),
            }
        };
        let cap = compact8::decode(counts.backlog_cap);
        let (partition, estimate) = pick_by_gap(&counts.backlogs, partitions, cap);
        (queue.normal_partition(partition), estimate)
    }

    pub fn pick_read(&self, queue: &TaskQueue, counts: &PartitionCounts) -> Poll {
        let partitions = if counts.is_valid() {
            counts.read.into()
        } else {
            // Polling only the root would be worse than polling partitions that do not exist.
            self.configured(&self.read_partitions, queue)
                .unwrap_or(DEFAULT_PARTITIONS)
        };
        let polls = {
            let mut polls = lock(&self.polls);
            match polls.get(queue) {
                Some(polls) => polls.clone(),
                None => polls.entry(queue.clone()).or_default().clone(),
            }
        };
        polls.pick(partitions, counts)
    }

    fn configured(&self, number: &PartitionNumber, queue: &TaskQueue) -> Option<i64> {
        let namespace = (self.namespace_names)(queue.namespace_id()).ok()?;
        let task_type = TaskQueueType::try_from(queue.task_type()).unwrap_or_default();
        Some(number.value((&namespace, queue.name(), task_type)).max(1))
    }
}

/// Chooses with probabilities proportional to how far the backlogs are below `cap`.
fn pick_by_gap(backlogs: &[u8], partitions: i64, cap: i64) -> (i64, i64) {
    let backlogs = usize::try_from(partitions)
        .ok()
        .and_then(|partitions| backlogs.get(..partitions));
    let gaps: Vec<i64> = match backlogs {
        Some(backlogs) if cap != 0 => backlogs
            .iter()
            .map(|backlog| (cap - compact8::decode(*backlog)).max(0))
            .collect(),
        _ => Vec::new(),
    };
    let Some((root, others)) = gaps
        .split_first()
        .filter(|(root, others)| **root > 0 || others.iter().any(|gap| *gap > 0))
    else {
        let partition = rand::random_range(0..partitions);
        return (partition, if partition == 0 { partitions } else { 0 });
    };
    let sum: i64 = others.iter().sum();
    let floor = sum as f64 * ROOT_PROBABILITY_FLOOR / (1.0 - ROOT_PROBABILITY_FLOOR);
    let root = (*root).max(floor.ceil() as i64);
    let total = sum + root;
    let mut choice = rand::random_range(0..total);
    if choice < root {
        return (0, random_round(total as f64 / root as f64));
    }
    choice -= root;
    for (partition, gap) in (1..).zip(others) {
        if choice < *gap {
            return (partition, 0);
        }
        choice -= gap;
    }
    (partitions - 1, 0)
}

/// Rounds up or down so that the average stays the same.
fn random_round(x: f64) -> i64 {
    let floor = x.floor();
    let up = rand::random::<f64>() < x - floor;
    floor as i64 + i64::from(up)
}

fn read_weight(backlog: u8) -> i64 {
    compact8::decode(backlog) + READ_WEIGHT_FLOOR
}

/// Chooses with probabilities that grow with the backlog. Returns `None` if there are no backlogs or not all
/// are known.
fn pick_by_backlog(partitions: usize, counts: &PartitionCounts) -> Option<usize> {
    let backlogs = counts.backlogs.get(..partitions)?;
    if counts.backlog_cap == 0 || backlogs.iter().all(|backlog| *backlog == 0) {
        return None;
    }
    let total = backlogs.iter().map(|backlog| read_weight(*backlog)).sum();
    let mut choice = rand::random_range(0..total);
    backlogs.iter().position(|backlog| {
        choice -= read_weight(*backlog);
        choice < 0
    })
}

fn pick_fewest_polls(polls: &[u32]) -> usize {
    let start = rand::random_range(0..polls.len());
    // The first of several equal ones.
    (start..polls.len())
        .chain(0..start)
        .min_by_key(|partition| polls[*partition])
        .unwrap_or(start)
}

impl Polls {
    fn pick(self: Arc<Self>, partitions: i64, counts: &PartitionCounts) -> Poll {
        let partitions = usize::try_from(partitions).unwrap_or(1);
        let partition = {
            let mut polls = lock(&self.0);
            polls.resize(partitions, 0);
            let partition =
                pick_by_backlog(partitions, counts).unwrap_or_else(|| pick_fewest_polls(&polls));
            polls[partition] += 1;
            partition
        };
        Poll {
            partition: i64::try_from(partition).unwrap_or(i64::MAX),
            polls: self,
        }
    }
}

impl Drop for Poll {
    fn drop(&mut self) {
        let mut polls = lock(&self.polls.0);
        // There may be fewer partitions now.
        if let Some(number) = usize::try_from(self.partition)
            .ok()
            .and_then(|partition| polls.get_mut(partition))
        {
            *number = number.saturating_sub(1);
        }
    }
}

#[cfg(test)]
mod tests;
