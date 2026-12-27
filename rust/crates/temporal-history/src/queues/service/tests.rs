use super::*;
use crate::queues::convert::{QueueState, is_task_acked, to_proto};
use crate::tasks::{DeleteStage, Key};
use temporal_common::backoff::policies::DEPENDENCY_TASK_NOT_COMPLETED_RESCHEDULE;
use temporal_dynamicconfig::{Collection, StaticClient, keys};

#[test]
fn checkpoint_retry_bounds() {
    let config = Collection::new(Arc::new(StaticClient::default()));
    let interval = keys::TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL.get(&config);
    let jitter = keys::TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT.get(&config);
    assert_eq!(interval.get(), Duration::from_secs(30));
    assert_eq!(jitter.get(), 0.15);
    let bases = [100, 200, 400, 800, 1600, 3200, 5000, 5000];
    for (attempt, ms) in (1..).zip(bases) {
        let base = Duration::from_millis(ms);
        let policy = CHECKPOINT_RETRY;
        assert_eq!(policy.base_delay(Duration::ZERO, attempt), Some(base));
        let delay = policy.next_delay(Duration::ZERO, attempt, &()).unwrap();
        assert!((base.0 * 4 / 5..base.0).contains(&delay.0));
    }
}

#[test]
#[ignore = "requires TestCloseCheckpointWindow from queue-checkpoints.yml"]
fn close_checkpoint_window() {
    let mut task = crate::queues::testing::namespace_task("a", 1);
    task.kind = TaskKind::CloseExecution {
        version: 0,
        skip_parent_verification: false,
        delete_after_close: false,
        delete_stage: DeleteStage::default(),
    };
    let replay = std::fs::read_to_string(std::env::var("CLOSE_REPLAY").unwrap()).unwrap();
    let mut elapsed = 0;
    let mut outcomes = Vec::new();
    for row in replay.lines() {
        let mut fields = row.split_whitespace();
        let attempt = fields.next().unwrap().parse().unwrap();
        let expected: i64 = fields.next().unwrap().parse().unwrap();
        let high = fields.next().unwrap().parse().unwrap();
        let acked: bool = fields.next().unwrap().parse().unwrap();
        let policy = DEPENDENCY_TASK_NOT_COMPLETED_RESCHEDULE;
        let base = policy.base_delay(Duration::ZERO, attempt).unwrap();
        let delay = policy.next_delay(Duration::ZERO, attempt, &()).unwrap();
        assert!((base.0 * 4 / 5..base.0).contains(&delay.0));
        // Replay the same fixed draw as Go, independent of the sampled delay.
        elapsed += base.0 * 9 / 10;
        assert_eq!(elapsed, expected);
        let state = QueueState {
            reader_scopes: BTreeMap::new(),
            exclusive_reader_high_watermark: Key::immediate(high),
        };
        let saved = to_proto(&state, false);
        assert_eq!(is_task_acked(&task, &saved).unwrap(), acked);
        if acked {
            outcomes.push(elapsed <= Duration::from_secs(45).0);
            elapsed = 0;
        }
    }
    assert_eq!(outcomes, [true, false]);
}
