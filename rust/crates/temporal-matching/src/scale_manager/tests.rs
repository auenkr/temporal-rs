//! Ported from `scale_manager_test.go`. Most tests call the job directly.

use std::collections::{BTreeMap, VecDeque};

use prost_types::Any;
use temporal_common::clock::EventTimeSource;
use temporal_common::headers::caller_type;
use temporal_common::metrics::{Capture, RecordedValue};
use temporal_common::tqid::TaskQueueFamily;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::deployment::v1::{
    DeploymentVersionData, WorkerDeploymentVersion, WorkerDeploymentVersionData,
};
use temporal_proto::temporal::server::api::persistence::v1::WorkerDeploymentData;
use temporal_proto::temporal::server::api::taskqueue::v1::{
    PhysicalTaskQueueInfo, TaskQueueVersionInfoInternal,
};
use tokio::time::sleep;

use super::*;
use crate::error::Error;
use crate::partition_scaler::{Settings as ScalerSettings, SimplePartitionScaler, Threshold};
use crate::testing::TokioTime;

type StdDuration = std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
struct Call {
    num_tasks: i32,
    target: i32,
    counts: Vec<u8>,
    private_state: Option<Any>,
}

#[derive(Default)]
struct TestScaler {
    /// After these, nothing changes.
    decisions: VecDeque<Decision>,
    calls: Vec<Call>,
}

#[derive(Clone, Default)]
struct SharedScaler(Arc<Mutex<TestScaler>>);

impl SharedScaler {
    fn calls(&self) -> Vec<Call> {
        lock(&self.0).calls.clone()
    }
}

impl PartitionScaler for SharedScaler {
    fn on_tasks(&mut self, _: i64, input: Input<'_>) -> Decision {
        let mut scaler = lock(&self.0);
        scaler.calls.push(Call {
            num_tasks: input.num_tasks,
            target: input.current_target,
            counts: input.backlog_counts.to_vec(),
            private_state: input.private_state.cloned(),
        });
        scaler.decisions.pop_front().unwrap_or(Decision::NoChange)
    }
}

#[derive(Default)]
struct TestHost {
    writes: Mutex<Vec<(PartitionScaleState, bool)>>,
    write_errors: Mutex<VecDeque<Error>>,
    infos: Mutex<Vec<PartitionScaleInfo>>,
    deployments: Mutex<Option<Error>>,
    describes: Mutex<Vec<DescribeTaskQueuePartitionRequest>>,
    /// The backlog of each partition and whether it is drained, or an error.
    partitions: Mutex<BTreeMap<i32, Result<(i64, bool)>>>,
}

impl TestHost {
    fn writes(&self) -> Vec<(PartitionScaleState, bool)> {
        lock(&self.writes).clone()
    }

    /// The numbers of partitions to read and write that others got to know.
    fn scales(&self) -> Vec<(i32, i32)> {
        let infos = lock(&self.infos);
        infos.iter().map(|info| (info.read, info.write)).collect()
    }

    fn info(&self) -> PartitionScaleInfo {
        lock(&self.infos).last().cloned().unwrap()
    }

    fn set_partitions(&self, partitions: impl IntoIterator<Item = (i64, bool)>) {
        let partitions = (0..).zip(partitions.into_iter().map(Ok));
        *lock(&self.partitions) = partitions.collect();
    }
}

#[async_trait]
impl ScaleHost for TestHost {
    async fn update_scale_state(&self, state: PartitionScaleState, sync: bool) -> Result<()> {
        if let Some(error) = lock(&self.write_errors).pop_front() {
            return Err(error);
        }
        lock(&self.writes).push((state, sync));
        Ok(())
    }

    fn set_partition_scale(&self, info: PartitionScaleInfo) {
        lock(&self.infos).push(info);
    }

    fn deployment_data(&self) -> Result<DeploymentData> {
        match &*lock(&self.deployments) {
            Some(error) => Err(error.clone()),
            None => Ok(DeploymentData::default()),
        }
    }

    async fn describe_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        _: Option<Instant>,
    ) -> Result<DescribeTaskQueuePartitionResponse> {
        let partition = request.task_queue_partition.clone().unwrap();
        lock(&self.describes).push(request);
        let Some(PartitionId::NormalPartitionId(id)) = partition.partition_id else {
            panic!("not a normal partition");
        };
        let (approximate_backlog_count, backlog_drained) =
            lock(&self.partitions).get(&id).cloned().unwrap()?;
        let queue = PhysicalTaskQueueInfo {
            internal_task_queue_status: vec![InternalTaskQueueStatus {
                approximate_backlog_count,
                backlog_drained,
                ..Default::default()
            }],
            ..Default::default()
        };
        let version = TaskQueueVersionInfoInternal {
            physical_task_queue_info: Some(queue),
        };
        Ok(DescribeTaskQueuePartitionResponse {
            versions_info_internal: [(String::new(), version)].into(),
            scale_info: Some(self.info()),
        })
    }
}

struct Fixture {
    worker: Worker,
    scaler: SharedScaler,
    host: Arc<TestHost>,
    metrics: Arc<Capture>,
    time: EventTimeSource,
}

fn settings() -> PartitionScaleManagerSettings {
    PartitionScaleManagerSettings {
        enabled: true,
        max_rate: 10.0,
        // No limit.
        shrink_ratio: 1.0,
        shrink_delta: 100,
        batch_size: 1,
        background_interval: Duration::HOUR,
        drain_buffer_time: Duration::HOUR,
        shadow_mode_log_interval: Duration::ZERO,
    }
}

/// Decisions are only reported.
fn shadow() -> PartitionScaleManagerSettings {
    PartitionScaleManagerSettings {
        enabled: false,
        shadow_mode_log_interval: Duration::MINUTE,
        ..settings()
    }
}

fn draining() -> PartitionScaleManagerSettings {
    PartitionScaleManagerSettings {
        drain_buffer_time: Duration::ZERO,
        ..settings()
    }
}

/// With four write partitions in the dynamic config.
fn parts(
    settings: PartitionScaleManagerSettings,
    scaler: impl PartitionScaler + 'static,
    metrics: &Arc<Capture>,
    time: Arc<dyn TimeSource>,
) -> ScaleManagerParts {
    let family = TaskQueueFamily::unchecked("nsid", "tq");
    ScaleManagerParts {
        partition: family.task_queue(TaskQueueType::Workflow).root_partition(),
        scaler: Box::new(scaler),
        settings: Box::new(move || settings.clone()),
        write_partitions: Box::new(|| 4),
        emit_gauges: Box::new(|| true),
        metrics: metrics.handler(),
        time,
        caller: CallerInfo::background("nsname", caller_type::BACKGROUND_LOW),
    }
}

fn numbers(metrics: &Capture, name: &str) -> Vec<f64> {
    let recordings = metrics.named(name).into_iter();
    let values = recordings.map(|recording| match recording.value {
        RecordedValue::Gauge(value) => value,
        RecordedValue::Counter(value) => value as f64,
        other => panic!("unexpected {other:?}"),
    });
    values.collect()
}

impl Fixture {
    fn new(
        settings: PartitionScaleManagerSettings,
        state: Option<PartitionScaleState>,
        decisions: impl IntoIterator<Item = Decision>,
    ) -> Self {
        let scaler = SharedScaler::default();
        lock(&scaler.0).decisions.extend(decisions);
        let host = Arc::new(TestHost::default());
        let metrics = Arc::new(Capture::default());
        let time = EventTimeSource::new();
        let shared = Arc::new(Shared::new(settings.batch_size));
        let parts = parts(
            settings.clone(),
            scaler.clone(),
            &metrics,
            Arc::new(time.clone()),
        );
        let mut worker = Worker::new(parts, shared, host.clone());
        worker.set_state(state, &settings);
        Self {
            worker,
            scaler,
            host,
            metrics,
            time,
        }
    }

    async fn add(&mut self, tasks: i64) {
        if self.worker.shared.add(tasks) {
            self.worker.call_scaler().await;
        }
    }

    async fn check_partitions(&mut self) {
        self.worker.update_backlog_and_drain_state().await;
    }

    fn state(&self) -> PartitionScaleState {
        self.worker.state.clone().unwrap()
    }

    /// The states that were written, with all of them written at once.
    fn written(&self) -> Vec<PartitionScaleState> {
        let writes = self.host.writes().into_iter();
        writes
            .map(|(state, sync)| {
                assert!(sync);
                state
            })
            .collect()
    }

    fn numbers(&self, name: &str) -> Vec<f64> {
        numbers(&self.metrics, name)
    }
}

fn bits(ids: impl IntoIterator<Item = i32>) -> Vec<u64> {
    let mut bits = BitSet::default();
    for id in ids {
        bits.set(id);
    }
    bits.0
}

fn target(partitions: i32) -> Decision {
    target_with(partitions, 0, None)
}

fn target_with(partitions: i32, backlog_cap: i32, private_state: Option<Any>) -> Decision {
    Decision::Target {
        partitions,
        backlog_cap,
        private_state,
        reason: "test".to_owned(),
    }
}

fn disable() -> Decision {
    Decision::Disable {
        reason: "test".to_owned(),
    }
}

fn private(value: &str) -> Option<Any> {
    Some(Any {
        type_url: "test".to_owned(),
        value: value.into(),
    })
}

/// A state with a backlog in the first partitions.
fn state(target: i32, backlogged: i32) -> PartitionScaleState {
    PartitionScaleState {
        target,
        max_target: target.max(backlogged),
        backlog_state: bits(0..backlogged),
        ..Default::default()
    }
}

#[test]
fn batches() {
    for (current_write, calls) in [(2, 3), (0, 4)] {
        let shared = Shared::new(5);
        shared.current_write.store(current_write, Ordering::SeqCst);
        for _ in 0..calls {
            assert!(!shared.add(3));
        }
        assert!(shared.add(3));
    }
}

/// The cooldown must not make a steady load look like bursts.
#[tokio::test]
async fn steady_arrival_rate() {
    for max_rate in [100.0, 0.33] {
        let threshold = |target_rate, seconds| Threshold {
            window: StdDuration::from_secs(seconds),
            target_rate,
        };
        let scaler_settings = ScalerSettings {
            enabled: true,
            ups: vec![threshold(500, 10), threshold(600, 5), threshold(800, 2)],
            downs: vec![threshold(100, 240)],
            backlog_cap: 2_000_000,
            min: 1,
            max: 200,
            ..Default::default()
        };
        let scaler = SimplePartitionScaler::new(
            Arc::new(move || scaler_settings.clone()),
            None,
            Box::new(|_, _| {}),
        );
        let settings = PartitionScaleManagerSettings {
            max_rate,
            batch_size: 100,
            shrink_ratio: 0.1,
            shrink_delta: 8,
            ..settings()
        };
        let mut f = Fixture::new(settings, Some(state(1, 0)), []);
        f.worker.parts.scaler = Box::new(scaler);
        f.worker.call_scaler().await;
        let mut steady = async |ticks| {
            for _ in 0..ticks {
                f.time.advance(Duration::from_millis(100));
                let mut wakes = false;
                for _ in 0..100 {
                    wakes |= f.worker.shared.add(1);
                }
                if wakes {
                    f.worker.call_scaler().await;
                }
            }
        };
        // Until the longest window for an increase is full.
        steady(100).await;
        steady(31).await;
        let targets = f.written().into_iter().map(|state| state.target);
        assert_eq!(targets.collect::<Vec<_>>(), [2], "{max_rate}");
        assert!(f.worker.shared.batch.load(Ordering::SeqCst) <= 100);
    }
}

#[test]
fn versions_with_tasks() {
    let version = |build_id: &str| {
        Some(WorkerDeploymentVersion {
            deployment_name: "old".to_owned(),
            build_id: build_id.to_owned(),
        })
    };
    let old = |version, status: VersionStatus| DeploymentVersionData {
        version,
        status: status.into(),
        ..Default::default()
    };
    let new = |status: VersionStatus, deleted| WorkerDeploymentVersionData {
        status: status.into(),
        deleted,
        ..Default::default()
    };
    let deployment = |versions: Vec<(&str, WorkerDeploymentVersionData)>| WorkerDeploymentData {
        versions: versions
            .into_iter()
            .map(|(build_id, data)| (build_id.to_owned(), data))
            .collect(),
        ..Default::default()
    };
    let data = DeploymentData {
        versions: vec![
            old(version("active"), VersionStatus::Inactive),
            old(version("drained"), VersionStatus::Drained),
            // Unversioned.
            old(None, VersionStatus::Inactive),
        ],
        deployments_data: [
            (
                "new".to_owned(),
                deployment(vec![
                    ("active", new(VersionStatus::Inactive, false)),
                    ("deleted", new(VersionStatus::Unspecified, true)),
                    ("drained", new(VersionStatus::Drained, false)),
                ]),
            ),
            (
                "old".to_owned(),
                deployment(vec![("active", new(VersionStatus::Inactive, false))]),
            ),
        ]
        .into(),
        ..Default::default()
    };
    let expected = ["new", "old"].map(|name| version::build_id_to_string_v32(name, "active"));
    assert_eq!(versions_to_describe(&data), expected);
}

#[tokio::test]
async fn missing_user_data_keeps_the_state() {
    let mut f = Fixture::new(settings(), Some(state(2, 2)), []);
    *lock(&f.host.deployments) = Some(Error::unavailable("no user data"));
    f.check_partitions().await;
    assert!(lock(&f.host.describes).is_empty());
    assert_eq!(f.state(), state(2, 2));
}

#[tokio::test]
async fn unavailable_partitions_keep_their_state() {
    let counts = |counts: [i64; 2]| Bytes::from(counts.map(compact8::encode).to_vec());
    let initial = PartitionScaleState {
        backlog_counts: counts([100, 200]),
        ..state(1, 2)
    };
    let mut f = Fixture::new(draining(), Some(initial.clone()), []);
    f.host.set_partitions([(50, false)]);
    let error = Error::failed_precondition("partition was not loaded");
    lock(&f.host.partitions).insert(1, Err(error));
    f.check_partitions().await;
    let expected = PartitionScaleState {
        backlog_counts: counts([50, 200]),
        ..initial
    };
    assert_eq!(f.host.writes(), [(expected, false)]);
    let describes = lock(&f.host.describes);
    assert_eq!(describes.len(), 2);
    assert!(describes.iter().all(|request| request.only_if_loaded));
}

#[tokio::test]
async fn a_decision_is_written_and_published() {
    let mut f = Fixture::new(settings(), None, [target(2)]);
    f.time.advance(Duration::SECOND);
    f.add(4).await;
    // All partitions of the dynamic config may have a backlog too.
    let expected = PartitionScaleState {
        target_version: NANOS_PER_SECOND,
        max_target: 2,
        ..state(2, 4)
    };
    assert_eq!(f.written(), [expected]);
    assert_eq!(f.host.scales(), [(4, 2)]);
    assert_eq!(f.numbers("partition_scale_read"), [0.0, 4.0]);
    assert_eq!(f.numbers("partition_scale_write"), [0.0, 2.0]);
    assert_eq!(f.numbers("partition_scale_target"), [0.0, 2.0]);
    assert_eq!(f.numbers("partition_scale_events"), [1.0]);
}

#[tokio::test]
async fn disabling_clears_the_state() {
    let settings = PartitionScaleManagerSettings {
        shrink_ratio: 0.1,
        shrink_delta: 8,
        ..settings()
    };
    let initial = PartitionScaleState {
        backlog_counts: vec![1, 2, 3, 4].into(),
        backlog_cap: 5,
        private_scaler_state: private("managed"),
        ..state(0, 4)
    };
    let mut f = Fixture::new(settings, Some(initial), [disable(), disable()]);
    f.add(3).await;
    let expected = PartitionScaleState {
        max_target: 4,
        ..Default::default()
    };
    assert_eq!(f.written(), [expected]);
    assert_eq!(f.host.scales(), [(4, 3), (0, 0)]);
    assert!(f.host.info().backlog_counts.is_empty());
    assert_eq!(f.host.info().backlog_cap, 0);

    // Nothing is left to do.
    f.time.advance(Duration::SECOND);
    f.add(3).await;
    assert_eq!(f.scaler.calls().len(), 2);
    assert_eq!(f.host.writes().len(), 1);
}

#[tokio::test]
async fn shadow_decisions_are_only_reported() {
    let settings = PartitionScaleManagerSettings {
        shadow_mode_log_interval: Duration::from_millis(10),
        ..shadow()
    };
    let decisions = [
        target_with(2, 0, private("1")),
        target_with(3, 0, private("2")),
        target(3),
    ];
    let initial = PartitionScaleState {
        private_scaler_state: private("managed"),
        ..state(5, 0)
    };
    let mut f = Fixture::new(settings, Some(initial), decisions);
    for tasks in [5, 4, 4] {
        f.add(tasks).await;
        f.time.advance(Duration::from_millis(110));
    }
    // The scaler always starts from the dynamic config.
    let calls = f.scaler.calls();
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|c| c.target == 0 && c.private_state.is_none())
    );
    // The only write gives up the control over the partitions.
    let expected = PartitionScaleState {
        max_target: 5,
        ..Default::default()
    };
    assert_eq!(f.written(), [expected]);
    assert_eq!(f.host.scales(), [(5, 5), (0, 0)]);
    // The first two are from the initial state and its release, the others from the decisions that
    // differ.
    assert_eq!(f.numbers("partition_scale_target"), [5.0, 0.0, 2.0, 3.0]);
    assert_eq!(f.numbers("partition_scale_read"), [5.0, 0.0, 0.0, 0.0]);
    assert_eq!(f.numbers("partition_scale_write"), [5.0, 0.0, 0.0, 0.0]);
    let events = f.metrics.named("partition_scale_events");
    assert_eq!(events.len(), 3);
    assert!(
        events
            .iter()
            .all(|e| e.tags["scaler_shadow_mode"] == "true")
    );
}

/// The interval has no effect when decisions are applied.
#[tokio::test]
async fn the_report_interval_is_for_shadow_decisions() {
    let settings = PartitionScaleManagerSettings {
        shadow_mode_log_interval: Duration::ZERO - Duration::SECOND,
        ..settings()
    };
    let mut f = Fixture::new(settings, None, [target(2)]);
    f.add(4).await;
    assert_eq!(f.written().len(), 1);
    assert_eq!(f.host.scales(), [(4, 2)]);
}

#[tokio::test]
async fn shadow_reports_are_limited() {
    let decisions = [target(2), target(2), target(2), target(3), disable()];
    let mut f = Fixture::new(shadow(), None, decisions);
    let reported = |f: &Fixture| f.numbers("partition_scale_target")[1..].to_vec();
    f.add(4).await;
    assert_eq!(reported(&f), [2.0]);
    // In the cooldown.
    f.add(4).await;
    assert_eq!(f.scaler.calls().len(), 1);
    f.time.advance(Duration::from_millis(110));
    f.add(4).await;
    assert_eq!(f.scaler.calls().len(), 2);
    assert_eq!(reported(&f), [2.0]);
    // The same target is not reported again.
    f.time.advance(Duration::MINUTE);
    f.add(4).await;
    assert_eq!(reported(&f), [2.0]);
    f.add(4).await;
    assert_eq!(reported(&f), [2.0, 3.0]);
    f.time.advance(Duration::MINUTE);
    f.add(4).await;
    assert_eq!(f.scaler.calls().len(), 5);
    assert_eq!(reported(&f), [2.0, 3.0]);
}

/// Also if the target returns to what was applied before.
#[tokio::test]
async fn shadow_targets_that_go_back_and_forth() {
    let decisions = [target(3), target(2), target(3)];
    let mut f = Fixture::new(shadow(), Some(state(2, 0)), decisions);
    for tasks in [2, 4, 4] {
        f.add(tasks).await;
        f.time.advance(Duration::MINUTE);
    }
    let targets = f.numbers("partition_scale_target");
    assert_eq!(targets, [2.0, 0.0, 3.0, 2.0, 3.0]);
}

#[tokio::test]
async fn shadow_mode_keeps_read_partitions() {
    let settings = PartitionScaleManagerSettings {
        drain_buffer_time: Duration::ZERO,
        ..shadow()
    };
    let mut f = Fixture::new(settings, Some(state(4, 10)), []);
    f.worker.call_scaler().await;
    f.check_partitions().await;
    assert!(lock(&f.host.describes).is_empty());
    let expected = PartitionScaleState {
        max_target: 10,
        ..state(0, 10)
    };
    assert_eq!(f.written(), [expected]);
    assert_eq!(f.host.scales(), [(10, 4), (10, 0)]);
}

#[tokio::test]
async fn no_change() {
    let encoded = compact8::encode(1000);
    let counts = vec![compact8::encode(500); 3];
    let initial = PartitionScaleState {
        backlog_cap: encoded.into(),
        backlog_counts: counts.clone().into(),
        ..state(3, 0)
    };
    let decisions = [Decision::NoChange, target_with(3, 1000, None)];
    let mut f = Fixture::new(settings(), Some(initial), decisions);
    f.add(3).await;
    f.add(3).await;
    let calls = f.scaler.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].counts, counts);
    assert!(f.host.writes().is_empty());
    assert_eq!(f.host.scales(), [(3, 3)]);
}

#[tokio::test]
async fn a_new_backlog_cap_is_written() {
    let mut f = Fixture::new(settings(), Some(state(3, 0)), [target_with(3, 1000, None)]);
    f.add(3).await;
    let encoded = i32::from(compact8::encode(1000));
    let written = f.written();
    assert_eq!((written[0].target, written[0].backlog_cap), (3, encoded));
    assert_eq!(f.host.info().backlog_cap, encoded);
}

#[tokio::test]
async fn cooldown() {
    let decisions = [
        target_with(2, 0, private("1")),
        target_with(4, 0, private("2")),
    ];
    let mut f = Fixture::new(settings(), None, decisions);
    f.add(4).await;
    f.add(7).await;
    assert_eq!(f.scaler.calls().len(), 1);
    f.time.advance(Duration::from_millis(110));
    f.add(1).await;
    let calls = f.scaler.calls();
    let calls = calls.iter().map(|c| (c.num_tasks, c.private_state.clone()));
    // No task is lost, and the scaler gets its state back.
    assert_eq!(calls.collect::<Vec<_>>(), [(4, None), (8, private("1"))]);
    let last = f.written().pop().unwrap();
    assert_eq!((last.target, last.private_scaler_state), (4, private("2")));
}

#[tokio::test]
async fn partitions_are_drained() {
    let settings = PartitionScaleManagerSettings {
        shrink_delta: 2,
        ..draining()
    };
    let mut f = Fixture::new(settings, Some(state(1, 10)), []);
    let set_drained = |f: &Fixture, drained: std::ops::Range<i32>| {
        f.host
            .set_partitions((0..10).map(|id| (0, drained.contains(&id))));
    };
    set_drained(&f, 7..10);
    f.check_partitions().await;
    assert_eq!(f.state().backlog_state, bits(0..7));
    // The first one is never drained, because it is needed.
    set_drained(&f, 0..7);
    f.check_partitions().await;
    assert_eq!(f.state().backlog_state, bits(0..1));
    assert_eq!(f.written().len(), 2);
    // No more than two stop to take tasks at once.
    assert_eq!(f.host.scales(), [(10, 8), (7, 5), (1, 1)]);
}

#[tokio::test]
async fn counts_are_written_with_drained_partitions() {
    let mut f = Fixture::new(draining(), Some(state(2, 4)), []);
    f.host
        .set_partitions([(500, false), (500, false), (0, true), (0, true)]);
    f.check_partitions().await;
    let count = compact8::encode(500);
    let expected = PartitionScaleState {
        max_target: 4,
        backlog_counts: vec![count, count, 0, 0].into(),
        ..state(2, 2)
    };
    assert_eq!(f.written(), [expected]);
    assert_eq!(f.host.scales(), [(4, 2), (2, 2)]);
}

#[tokio::test]
async fn partitions_that_cannot_be_drained() {
    // With a backlog.
    let mut f = Fixture::new(draining(), Some(state(2, 4)), []);
    f.host.set_partitions([(0, false); 4]);
    f.check_partitions().await;
    assert!(f.host.writes().is_empty());

    // Too soon after the last change.
    let mut f = Fixture::new(settings(), Some(state(2, 4)), []);
    f.host.set_partitions([(0, true); 4]);
    f.check_partitions().await;
    assert!(f.host.writes().is_empty());
    f.time.advance(Duration::HOUR);
    f.check_partitions().await;
    assert_eq!(f.written().len(), 1);

    // They do not know the current state.
    let mut f = Fixture::new(draining(), Some(state(2, 4)), []);
    f.host.set_partitions([(0, true); 4]);
    lock(&f.host.infos)[0].version = 7;
    f.check_partitions().await;
    assert!(f.host.writes().is_empty());
}

#[tokio::test]
async fn counts_alone_are_not_written_at_once() {
    let mut f = Fixture::new(settings(), Some(state(2, 2)), []);
    f.host.set_partitions([(500, false); 2]);
    f.check_partitions().await;
    let expected = PartitionScaleState {
        backlog_counts: vec![compact8::encode(500); 2].into(),
        ..state(2, 2)
    };
    assert_eq!(f.host.writes(), [(expected.clone(), false)]);
    assert_eq!(f.host.info().backlog_counts, expected.backlog_counts);
    assert_eq!(f.host.info().write, 2);
    f.check_partitions().await;
    assert_eq!(f.host.writes().len(), 1);
}

#[tokio::test]
async fn failed_writes_have_no_effect() {
    let mut f = Fixture::new(settings(), None, [target(2), target(3)]);
    lock(&f.host.write_errors).push_back(Error::unavailable("boom"));
    f.add(4).await;
    assert!(f.host.scales().is_empty());
    assert!(f.worker.state.is_none());
    // There is no cooldown.
    f.add(4).await;
    assert_eq!(f.written()[0].target, 3);
    assert_eq!(f.host.scales(), [(4, 3)]);
}

#[test]
fn write_partitions_shrink_slowly() {
    for (target, backlogged, shrink_ratio, shrink_delta, write) in [
        (10, 10, 0.1, 8, 10),
        (2, 10, 0.1, 8, 9),
        (2, 200, 0.1, 8, 192),
        (2, 10, 1.0, 100, 2),
        (2, 5, 0.0, 8, 4),
        (9, 10, 0.1, 8, 9),
    ] {
        let settings = PartitionScaleManagerSettings {
            shrink_ratio,
            shrink_delta,
            ..settings()
        };
        let state = PartitionScaleState {
            target_version: 12345,
            ..state(target, backlogged)
        };
        let info = info_of(Some(&state), &settings);
        assert_eq!((info.read, info.write), (backlogged, write));
        assert_eq!(info.version, 12345);
    }
    assert_eq!(info_of(None, &settings()), PartitionScaleInfo::default());
}

#[test]
fn merges_states() {
    const NOW: i64 = 1000;
    let merge = |active: &PartitionScaleState, other: &PartitionScaleState| {
        merge_scale_states(Some(active), Some(other), NOW)
    };
    let state = |target, max_target, target_version, ids: &[i32]| PartitionScaleState {
        target,
        max_target,
        target_version,
        backlog_state: bits(ids.iter().copied()),
        ..Default::default()
    };

    let active = state(4, 0, 10, &[0, 1, 2, 3]);
    assert_eq!(merge_scale_states(Some(&active), None, NOW), None);
    assert_eq!(merge_scale_states(None, None, NOW), None);

    // The active table has no metadata yet.
    let other = PartitionScaleState {
        backlog_counts: vec![1, 2, 3].into(),
        backlog_cap: 7,
        ..state(2, 6, 10, &[0, 1, 2, 3, 4, 5])
    };
    let merged = merge_scale_states(None, Some(&other), NOW).unwrap();
    let expected = PartitionScaleState {
        target_version: NOW,
        ..other
    };
    assert_eq!(merged, expected);
    let empty = PartitionScaleState::default();
    let merged = merge_scale_states(None, Some(&empty), NOW).unwrap();
    assert_eq!(merged.target_version, NOW);

    // The other one has partitions that the active one does not know.
    let merged = merge(&state(2, 8, 20, &[0, 1, 2]), &state(6, 6, 10, &[0, 1, 5]));
    assert_eq!(merged.unwrap(), state(2, 8, NOW, &[0, 1, 2, 5]));

    // The other one is newer.
    let other = PartitionScaleState {
        backlog_cap: 3,
        ..state(2, 8, 20, &[0, 1, 7])
    };
    let merged = merge(&state(6, 6, 10, &[0, 1, 2, 3, 4, 5]), &other);
    let expected = PartitionScaleState {
        backlog_cap: 3,
        ..state(2, 8, NOW, &[0, 1, 2, 3, 4, 5, 7])
    };
    assert_eq!(merged.unwrap(), expected);

    // The other one has nothing new.
    let active = state(4, 6, 20, &[0, 1, 2, 3, 4]);
    assert_eq!(merge(&active, &state(6, 6, 10, &[0, 1, 2])), None);
}

/// The job itself, with its timer and the signal of a full batch.
#[tokio::test(start_paused = true)]
async fn background() {
    let settings = PartitionScaleManagerSettings {
        batch_size: 5,
        background_interval: Duration::MINUTE,
        ..settings()
    };
    let scaler = SharedScaler::default();
    let (host, metrics) = (Arc::new(TestHost::default()), Arc::new(Capture::default()));
    host.set_partitions([(500, false); 4]);
    let metrics = Arc::new(metrics);
    let parts = parts(settings, scaler.clone(), &metrics, TokioTime::started_now());
    let manager = ScaleManager::new(parts);
    // Tasks count before the start.
    manager.added_tasks(4);
    manager.start(Some(state(4, 0)), host.clone());
    manager.start(None, host.clone());
    for _ in 0..3 {
        manager.added_tasks(4);
        sleep(StdDuration::from_millis(1)).await;
    }
    assert!(scaler.calls().is_empty());
    manager.added_tasks(4);
    sleep(StdDuration::from_millis(1)).await;
    assert_eq!(scaler.calls()[0].num_tasks, 20);

    // Without tasks, the scaler can still reduce the number. Then the backlog is updated.
    sleep(StdDuration::from_secs(70)).await;
    let calls = scaler.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].num_tasks, 0);
    assert_eq!(host.writes().len(), 1);

    manager.stop();
    manager.stopped().await;
    assert_eq!(
        numbers(&metrics, "partition_scale_read").last(),
        Some(&-1.0)
    );
    sleep(StdDuration::from_secs(600)).await;
    assert_eq!(scaler.calls().len(), 2);
}

#[tokio::test]
async fn stops_before_the_start() {
    let metrics = Arc::new(Capture::default());
    let time = Arc::new(EventTimeSource::new());
    let parts = parts(settings(), SharedScaler::default(), &metrics, time);
    let manager = ScaleManager::new(parts);
    manager.stop();
    manager.stopped().await;
    assert_eq!(numbers(&metrics, "partition_scale_target"), [-1.0]);
}
