use bytes::Bytes;
use temporal_common::error::ServiceError;
use temporal_common::tqid::TaskQueueFamily;

use super::compact8::{decode, encode};
use super::*;

impl Poll {
    /// The current polls of all partitions.
    pub fn numbers(&self) -> Vec<u32> {
        lock(&self.polls.0).clone()
    }
}

fn balancer() -> LoadBalancer {
    LoadBalancer {
        namespace_names: Arc::new(|_: &str| Ok("namespace".into())),
        read_partitions: Property::fixed(3),
        write_partitions: Property::fixed(5),
        polls: Mutex::default(),
    }
}

fn queue(task_type: TaskQueueType) -> TaskQueue {
    TaskQueueFamily::unchecked("namespace-id", "q").task_queue(task_type)
}

fn counts(partitions: i32, cap: i64, backlogs: &[i64]) -> PartitionCounts {
    PartitionCounts {
        read: partitions,
        write: partitions,
        backlog_cap: encode(cap),
        backlogs: backlogs.iter().map(|n| encode(*n)).collect::<Bytes>(),
    }
}

fn pick(polls: &Arc<Polls>, partitions: i64) -> Poll {
    polls.clone().pick(partitions, &PartitionCounts::default())
}

fn max(polls: &Polls) -> u32 {
    *lock(&polls.0).iter().max().unwrap()
}

#[track_caller]
fn assert_near(expected: f64, actual: usize, delta: f64) {
    let actual = actual as f64;
    assert!((actual - expected).abs() <= delta, "{actual} != {expected}");
}

#[test]
fn balances_polls() {
    let polls = Arc::new(Polls::default());
    let mut current: Vec<_> = (0..4).map(|_| pick(&polls, 4)).collect();
    assert_eq!(*lock(&polls.0), [1; 4]);
    current.pop();
    current.push(pick(&polls, 4));
    assert_eq!(*lock(&polls.0), [1; 4]);
    current.push(pick(&polls, 4));
    assert_eq!(max(&polls), 2);
    drop(current);
    assert_eq!(*lock(&polls.0), [0; 4]);
}

#[test]
fn separate_task_types() {
    let balancer = balancer();
    let none = PartitionCounts::default();
    let workflow = balancer.pick_read(&queue(TaskQueueType::Workflow), &none);
    let activity = balancer.pick_read(&queue(TaskQueueType::Activity), &none);
    let another = balancer.pick_read(&queue(TaskQueueType::Workflow), &none);
    assert!(Arc::ptr_eq(&workflow.polls, &another.polls));
    assert!(!Arc::ptr_eq(&workflow.polls, &activity.polls));
}

#[test]
fn concurrent_polls() {
    let polls = Arc::new(Polls::default());
    let current: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..40).map(|_| scope.spawn(|| pick(&polls, 4))).collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    assert_eq!(current.len(), 40);
    assert_eq!(*lock(&polls.0), [10; 4]);
}

#[test]
fn changing_number_of_partitions() {
    let polls = Arc::new(Polls::default());
    let mut current = Vec::new();
    for (partitions, expected) in [(2, 1), (2, 1), (4, 1), (4, 1), (2, 2), (2, 2), (2, 3)] {
        current.push(pick(&polls, partitions));
        assert_eq!(max(&polls), expected);
    }
    drop(current);
    let _current = [pick(&polls, 2), pick(&polls, 2)];
    assert_eq!(max(&polls), 1);
    let _another = pick(&polls, 2);
    assert_eq!(max(&polls), 2);
}

#[test]
fn numbers_of_partitions() {
    let mut balancer = balancer();
    let queue = queue(TaskQueueType::Workflow);
    let none = PartitionCounts::default();
    assert_eq!(balancer.pick_read(&queue, &none).numbers().len(), 3);
    for _ in 0..50 {
        let (partition, estimate) = balancer.pick_write(&queue, &none);
        assert!(partition.partition_id() < 5);
        assert_eq!(estimate, if partition.is_root() { 5 } else { 0 });
    }
    balancer.read_partitions = Property::fixed(0);
    assert_eq!(balancer.pick_read(&queue, &none).numbers().len(), 1);
    balancer.namespace_names = Arc::new(|_: &str| Err(ServiceError::not_found("x")));
    assert_eq!(balancer.pick_read(&queue, &none).numbers().len(), 4);
    let root = (queue.root_partition(), 1);
    assert_eq!(balancer.pick_write(&queue, &none), root);
}

#[test]
fn polls_ignore_incomplete_backlogs() {
    let queue = queue(TaskQueueType::Activity);
    for counts in [
        counts(4, 0, &[]),
        counts(4, 0, &[0, 0, 0, 1000]),
        counts(4, 32, &[0, 1000]),
        counts(4, 32, &[0; 4]),
    ] {
        let balancer = balancer();
        let polls: Vec<_> = (0..8)
            .map(|_| balancer.pick_read(&queue, &counts))
            .collect();
        assert_eq!(polls[0].numbers(), [2; 4]);
    }
}

#[test]
fn polls_follow_backlogs() {
    let many: Vec<_> = (0..32).map(|i| if i % 2 == 0 { 32 } else { 128 }).collect();
    for backlogs in [&[32, 128][..], &[32, 64, 96, 128], &many, &[0, 0, 0, 1000]] {
        let counts = counts(backlogs.len() as i32, 32, backlogs);
        let polls = Arc::new(Polls::default());
        let current: Vec<_> = (0..100_000)
            .map(|_| polls.clone().pick(backlogs.len() as i64, &counts))
            .collect();
        let total: i64 = backlogs.iter().map(|n| decode(encode(*n)) + 32).sum();
        for (backlog, number) in backlogs.iter().zip(current[0].numbers()) {
            let weight = (decode(encode(*backlog)) + 32) as f64 / total as f64;
            assert_near(100_000.0 * weight, number as usize, 1000.0);
        }
        drop(current);
        assert_eq!(max(&polls), 0);
    }
}

/// Returns how many of `n` tasks each partition gets, and the sum of the estimates.
fn write(n: usize, counts: &PartitionCounts) -> (Vec<usize>, i64) {
    let (balancer, queue) = (balancer(), queue(TaskQueueType::Activity));
    let mut numbers = vec![0; counts.write as usize];
    let mut sum = 0;
    for _ in 0..n {
        let (partition, estimate) = balancer.pick_write(&queue, counts);
        numbers[partition.partition_id() as usize] += 1;
        assert_eq!(estimate > 0, partition.is_root());
        sum += estimate;
    }
    (numbers, sum)
}

#[test]
fn tasks_are_uniform_without_backlogs() {
    // Also if all backlogs are too large, or not all are known.
    for counts in [
        counts(4, 0, &[]),
        counts(4, 1000, &[1000, 2000, 1000, 1000]),
        counts(4, 1000, &[0, 500]),
    ] {
        let (numbers, sum) = write(40_000, &counts);
        for number in &numbers {
            assert_near(10_000.0, *number, 600.0);
        }
        assert_eq!(sum, 4 * numbers[0] as i64);
    }
}

#[test]
fn tasks_go_to_short_backlogs() {
    let counts = counts(2, 21_000_000, &[0, 13_000_000]);
    let cap = decode(counts.backlog_cap);
    let gap = cap - decode(counts.backlogs[1]);
    let (numbers, sum) = write(100_000, &counts);
    let expected = 100_000.0 * cap as f64 / (cap + gap) as f64;
    assert_near(expected, numbers[0], 1000.0);
    assert_near(100_000.0, sum as usize, 1500.0);
}

#[test]
fn the_root_always_gets_some_tasks() {
    let (numbers, sum) = write(100_000, &counts(2, 50, &[50, 0]));
    // 1 of 33, because a gap of 32 is rounded up to at least one task.
    assert_near(100_000.0 / 33.0, numbers[0], 400.0);
    assert_near(100_000.0, sum as usize, 13_000.0);

    let mut backlogs = [0; 32];
    backlogs[0] = 1000;
    backlogs[31] = 900;
    let counts = counts(32, 1000, &backlogs);
    let cap = decode(counts.backlog_cap);
    let last = cap - decode(counts.backlogs[31]);
    let others = 30 * cap + last;
    let root = (others as f64 * 0.01 / 0.99).ceil() as i64;
    let (numbers, _) = write(100_000, &counts);
    let expected = 100_000.0 * last as f64 / (others + root) as f64;
    assert_near(expected, numbers[31], expected * 0.3);
}
