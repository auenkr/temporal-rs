//! Replays the operations that `evals/history/testdata/` ran on the mutable state of the pinned Go server, and
//! compares events, errors, tasks and the written state. `.github/workflows/history-compat.yml`
//! runs it.

#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Write as _};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use prost::Message;
use serde::{Deserialize, Deserializer};
use temporal_common::error::ServiceError;
use temporal_history::constants::BUFFERED_EVENT_ID;
use temporal_history::error::{Error, NamespaceKey, Result};
use temporal_history::tasks::{Category, CategoryType, Key, Task, WorkflowKey, serialization};
use temporal_history::time::{Duration, Time, from_proto_timestamp};
use temporal_history::workflow::mutable_state::{
    ActivityStart, ExternalWorkflow, MutableState, Namespace, Settings, Shard, StickyClearReason,
    Stored, TransactionPolicy, WorkflowEvents, WorkflowMutableState, WorkflowMutation,
    WorkflowSnapshot, WorkflowTaskCompletionLimits, WorkflowTaskFailure, WorkflowTaskStart,
};
use temporal_persistence::tasks as categories;
use temporal_proto::temporal::api::command::v1 as command;
use temporal_proto::temporal::api::history::v1::{self as history, HistoryEvent};
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::historyservice::v1 as service;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

/// Mismatches that are printed in full.
const PRINTED: usize = 12;

#[derive(Clone, Debug, PartialEq)]
struct Blob(Vec<u8>);

impl<'de> Deserialize<'de> for Blob {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let bytes = BASE64_STANDARD.decode(text);
        bytes.map(Self).map_err(serde::de::Error::custom)
    }
}

impl Blob {
    fn decode<M: Message + Default>(&self) -> M {
        M::decode(&self.0[..]).expect("message of the reference program")
    }
}

/// Go writes empty slices and maps as null.
fn nullable<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Case {
    seed: i64,
    start: i64,
    random: f64,
    settings: BTreeMap<String, i64>,
    namespaces: Vec<NamespaceRecord>,
    #[serde(rename = "WorkflowID")]
    workflow_id: String,
    #[serde(rename = "RunID")]
    run_id: String,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct NamespaceRecord {
    detail: Blob,
    global: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Step {
    op: String,
    now: i64,
    #[serde(deserialize_with = "nullable")]
    i: Vec<i64>,
    #[serde(deserialize_with = "nullable")]
    s: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    m: Vec<Option<Blob>>,
    error: Option<Failure>,
    event: Option<Blob>,
    result: i64,
    next: i64,
    size: i64,
    clock: i64,
    closed: Option<Closed>,
}

impl Step {
    fn message<M: Message + Default>(&self, index: usize) -> Option<M> {
        self.m[index].as_ref().map(Blob::decode)
    }

    fn required<M: Message + Default>(&self, index: usize) -> M {
        self.message(index).expect("message")
    }

    /// All messages from this one on.
    fn rest<M: Message + Default>(&self, index: usize) -> Vec<M> {
        (index..self.m.len()).map(|i| self.required(i)).collect()
    }

    fn enumeration<E: TryFrom<i32>>(&self, index: usize) -> E {
        let value = i32::try_from(self.i[index]).unwrap();
        E::try_from(value).ok().expect("known value")
    }

    fn flag(&self, index: usize) -> bool {
        self.i[index] != 0
    }

    fn text(&self, index: usize) -> String {
        self.s[index].clone()
    }

    fn target(&self) -> ExternalWorkflow {
        ExternalWorkflow {
            namespace: self.text(0),
            namespace_id: self.text(1),
            execution: temporal_proto::temporal::api::common::v1::WorkflowExecution {
                workflow_id: self.text(2),
                run_id: self.text(3),
            },
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct Failure {
    code: i32,
    message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Closed {
    info: Blob,
    state: Blob,
    next: i64,
    condition: i64,
    version: i64,
    checksum: Option<Blob>,

    activities: BTreeMap<i64, Blob>,
    timers: BTreeMap<String, Blob>,
    children: BTreeMap<i64, Blob>,
    cancels: BTreeMap<i64, Blob>,
    signals: BTreeMap<i64, Blob>,
    #[serde(deserialize_with = "nullable")]
    requested: BTreeSet<String>,

    #[serde(deserialize_with = "nullable")]
    deleted_activities: BTreeSet<i64>,
    #[serde(deserialize_with = "nullable")]
    deleted_timers: BTreeSet<String>,
    #[serde(deserialize_with = "nullable")]
    deleted_children: BTreeSet<i64>,
    #[serde(deserialize_with = "nullable")]
    deleted_cancels: BTreeSet<i64>,
    #[serde(deserialize_with = "nullable")]
    deleted_signals: BTreeSet<i64>,
    #[serde(deserialize_with = "nullable")]
    deleted_requested: BTreeSet<String>,

    #[serde(deserialize_with = "nullable")]
    buffered: Vec<Blob>,
    clear_buffered: bool,

    #[serde(deserialize_with = "nullable")]
    tasks: Vec<TaskRecord>,
    #[serde(deserialize_with = "nullable")]
    deleted_tasks: Vec<TaskKey>,
    #[serde(deserialize_with = "nullable")]
    batches: Vec<Batch>,

    history_size: i64,
    record: Blob,
    expected: (i64, i64),
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TaskRecord {
    category: i32,
    blob: Blob,
    #[serde(flatten)]
    key: AssignedKey,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct AssignedKey {
    #[serde(rename = "ID")]
    id: i64,
    sec: i64,
    nanos: i64,
}

impl AssignedKey {
    fn new(id: i64, time: Time) -> Self {
        Self {
            id,
            sec: time.timestamp(),
            nanos: i64::from(time.timestamp_subsec_nanos()),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct TaskKey {
    category: i32,
    #[serde(flatten)]
    key: AssignedKey,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Batch {
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    #[serde(rename = "WorkflowID")]
    workflow_id: String,
    #[serde(rename = "RunID")]
    run_id: String,
    token: Option<Blob>,
    previous: i64,
    transaction: i64,
    events: Vec<Blob>,
}

struct ReplayShard {
    now: AtomicI64,
    clock: AtomicI64,
    random: f64,
}

impl ReplayShard {
    fn vector_clock(clock: i64) -> VectorClock {
        VectorClock {
            shard_id: 1,
            clock,
            cluster_id: 1,
        }
    }
}

impl Shard for ReplayShard {
    fn now(&self) -> Time {
        time(self.now.load(Ordering::Relaxed))
    }

    fn generate_task_ids(&self, count: usize) -> Result<Vec<i64>> {
        let count = i64::try_from(count).unwrap();
        let first = self.clock.fetch_add(count, Ordering::Relaxed);
        Ok((first..first + count).collect())
    }

    fn new_vector_clock(&self) -> Result<VectorClock> {
        Ok(Self::vector_clock(self.generate_task_ids(1)?[0]))
    }

    fn current_vector_clock(&self) -> VectorClock {
        Self::vector_clock(self.clock.load(Ordering::Relaxed))
    }

    fn add_speculative_workflow_task_timeout_task(&self, _: Task) -> Result<()> {
        Ok(())
    }

    fn cache_event(&self, _: &WorkflowKey, _: &HistoryEvent) {}

    fn current_cluster_name(&self) -> String {
        "active".to_owned()
    }

    fn cluster_name_for_failover_version(&self, is_global: bool, version: i64) -> String {
        let is_standby = is_global && version % 10 == 2;
        if is_standby { "standby" } else { "active" }.to_owned()
    }

    fn is_version_from_same_cluster(&self, a: i64, b: i64) -> bool {
        (a - b) % 10 == 0
    }

    fn new_history_branch(
        &self,
        workflow: &WorkflowKey,
        _: Duration,
        _: Duration,
        _: Duration,
    ) -> Result<Bytes> {
        Ok(format!("branch of {}", workflow.run_id).into())
    }

    fn random(&self) -> f64 {
        self.random
    }
}

fn time(nanos: i64) -> Time {
    Time::from_timestamp_nanos(nanos)
}

fn settings(case: &Case) -> Settings {
    // The reference world in evals/history explicitly disables CHASM.
    let mut settings = Settings {
        chasm_workflow_root_on_start: false,
        ..Settings::default()
    };
    for (name, &value) in &case.settings {
        let size = usize::try_from(value).unwrap();
        let flag = value != 0;
        match &name[..] {
            "checksum_generate_probability" => settings.checksum_generate_probability = value,
            "checksum_verify_probability" => settings.checksum_verify_probability = value,
            "tombstone_count_limit" => settings.tombstone_count_limit = size,
            "maximum_buffered_events_batch" => settings.maximum_buffered_events_batch = size,
            "enable_transition_history" => settings.enable_transition_history = flag,
            "replication_multiple_batches" => settings.replication_multiple_batches = flag,
            "enable_activity_retry_stamp_increment" => {
                settings.enable_activity_retry_stamp_increment = flag;
            }
            "enable_workflow_task_stamp_increment_on_failure" => {
                settings.enable_workflow_task_stamp_increment_on_failure = flag;
            }
            _ => panic!("unknown setting {name}"),
        }
    }
    settings
}

/// What Go's `serviceerror.ToStatus` tells about the error.
fn describe(error: &Error) -> Failure {
    let error = match error {
        Error::Service(error) => error.clone(),
        Error::Persistence(error) => ServiceError::from(error.clone()),
        other => ServiceError::unknown(other.to_string()),
    };
    Failure {
        code: error.code() as i32,
        message: error.message().to_owned(),
    }
}

/// Differences between Go and Rust after one step.
#[derive(Default)]
struct Differences(Vec<String>);

impl Differences {
    fn compare<T: Debug + PartialEq>(&mut self, what: impl std::fmt::Display, go: &T, rust: &T) {
        if go == rust {
            return;
        }
        let (go, rust) = (format!("{go:#?}"), format!("{rust:#?}"));
        let (go, rust): (Vec<_>, Vec<_>) = (go.lines().collect(), rust.lines().collect());
        let start = go.iter().zip(&rust).take_while(|(a, b)| a == b).count();
        let end = go.iter().rev().zip(rust.iter().rev());
        let end = end.take_while(|(a, b)| a == b).count();
        let end = end.min(go.len().min(rust.len()) - start);
        let mut text = format!("{what}");
        // The lines that lead to the difference, by indentation.
        let indentation = |line: &str| line.len() - line.trim_start().len();
        let mut limit = go.get(start).map_or(0, |line| indentation(line));
        let mut path = Vec::new();
        for line in go[..start].iter().rev() {
            if indentation(line) < limit {
                limit = indentation(line);
                path.push(line.trim());
            }
        }
        for line in path.iter().rev() {
            write!(text, " {line}").unwrap();
        }
        for (side, lines) in [("go", &go), ("rust", &rust)] {
            for line in lines[start..lines.len() - end].iter().take(12) {
                write!(text, "\n    {side:4} {}", line.trim()).unwrap();
            }
        }
        self.0.push(text);
    }

    fn blob<M: Debug + Message + Default + PartialEq>(
        &mut self,
        what: impl std::fmt::Display,
        go: &Blob,
        rust: &Stored<M>,
    ) {
        self.compare(what, &go.decode::<M>(), &**rust);
    }

    fn map<K, M>(&mut self, what: &str, go: &BTreeMap<K, Blob>, rust: &BTreeMap<K, Stored<M>>)
    where
        K: Clone + Debug + Ord,
        M: Debug + Message + Default + PartialEq,
    {
        let keys = |keys: Vec<&K>| keys.into_iter().cloned().collect::<Vec<K>>();
        self.compare(
            format!("keys of {what}"),
            &keys(go.keys().collect()),
            &keys(rust.keys().collect()),
        );
        for (key, go) in go {
            if let Some(rust) = rust.get(key) {
                self.blob(format!("{what} {key:?}"), go, rust);
            }
        }
    }

    fn blobs(&mut self, what: &str, go: &[Blob], rust: &[Stored<HistoryEvent>]) {
        self.compare(format!("number of {what}"), &go.len(), &rust.len());
        for (index, (go, rust)) in go.iter().zip(rust).enumerate() {
            self.blob(format!("{what} {index}"), go, rust);
        }
    }

    fn task(&mut self, go_category: i32, go: &Blob, category: Category, rust: &Task) {
        let blob = serialization::serialize(rust)
            .expect("serialized task")
            .data;
        self.compare("category", &go_category, &category.id);
        if go_category != category.id || go.0 == blob {
            return;
        }
        let blob = Blob(blob);
        let decode: fn(&Blob) -> String = match category.id {
            categories::CATEGORY_ID_TRANSFER => {
                |b| format!("{:#?}", b.decode::<pb::TransferTaskInfo>())
            }
            categories::CATEGORY_ID_TIMER => |b| format!("{:#?}", b.decode::<pb::TimerTaskInfo>()),
            categories::CATEGORY_ID_VISIBILITY => {
                |b| format!("{:#?}", b.decode::<pb::VisibilityTaskInfo>())
            }
            categories::CATEGORY_ID_REPLICATION => {
                |b| format!("{:#?}", b.decode::<pb::ReplicationTaskInfo>())
            }
            categories::CATEGORY_ID_ARCHIVAL => {
                |b| format!("{:#?}", b.decode::<pb::ArchivalTaskInfo>())
            }
            categories::CATEGORY_ID_OUTBOUND => |b| {
                let mut info = b.decode::<pb::OutboundTaskInfo>();
                if let Some(pb::outbound_task_info::TaskDetails::WorkerCommandsTask(task)) =
                    &mut info.task_details
                {
                    // Go groups activity cancellations by queue while iterating a map.
                    task.commands.sort_by_cached_key(Message::encode_to_vec);
                }
                format!("{info:#?}")
            },
            id => panic!("unknown category {id}"),
        };
        let (go, rust) = (decode(go), decode(&blob));
        // Go writes fields of a oneof last, so equal tasks can have different bytes.
        let lines = |text: &str| text.lines().map(str::to_owned).collect::<Vec<_>>();
        self.compare(
            format!("{} task", category.name),
            &lines(&go),
            &lines(&rust),
        );
    }
}

/// What an operation returned.
#[derive(Default)]
struct Outcome {
    event: Option<HistoryEvent>,
    result: i64,
}

impl From<()> for Outcome {
    fn from((): ()) -> Self {
        Self::default()
    }
}

impl From<HistoryEvent> for Outcome {
    fn from(event: HistoryEvent) -> Self {
        Some(event).into()
    }
}

impl From<Option<HistoryEvent>> for Outcome {
    fn from(event: Option<HistoryEvent>) -> Self {
        Self { event, result: 0 }
    }
}

impl From<i64> for Outcome {
    fn from(result: i64) -> Self {
        Self {
            event: None,
            result,
        }
    }
}

struct Replay {
    shard: Arc<ReplayShard>,
    settings: Settings,
    is_global: bool,
    namespaces: Vec<Arc<Namespace>>,
    details: Vec<pb::NamespaceDetail>,
    state: MutableState,
}

impl Replay {
    fn new(case: &Case) -> Self {
        let shard = Arc::new(ReplayShard {
            now: AtomicI64::new(case.start),
            clock: AtomicI64::new(case.steps[0].clock),
            random: case.random,
        });
        let is_global = case.namespaces[0].global;
        let details: Vec<pb::NamespaceDetail> =
            case.namespaces.iter().map(|n| n.detail.decode()).collect();
        let namespaces = load(&details, is_global);
        let state = MutableState::new(
            Arc::clone(&shard) as Arc<dyn Shard>,
            settings(case),
            Arc::clone(&namespaces[0]),
            &case.workflow_id,
            &case.run_id,
            time(case.start),
        );
        let mut replay = Self {
            shard,
            settings: settings(case),
            is_global,
            namespaces,
            details,
            state,
        };
        replay.provide_namespaces();
        replay
    }

    fn provide_namespaces(&mut self) {
        for (namespace, detail) in self.namespaces.iter().zip(&self.details) {
            let info = detail.info.as_ref().unwrap();
            for key in [
                NamespaceKey::Id(info.id.clone()),
                NamespaceKey::Name(info.name.clone()),
            ] {
                let provided = self.state.provide_namespace(key, Ok(Arc::clone(namespace)));
                provided.expect("provided namespace");
            }
        }
    }

    fn step(&mut self, step: &Step) -> Differences {
        let mut differences = Differences::default();
        self.shard.now.store(step.now, Ordering::Relaxed);
        let outcome = if let Some(closed) = &step.closed {
            self.close(step, closed, &mut differences)
                .map(Outcome::from)
        } else {
            self.apply(step)
        };
        match (&step.error, outcome) {
            (None, Ok(outcome)) => {
                let mut event = step.event.as_ref().map(Blob::decode::<HistoryEvent>);
                // Pausing fails the workflow task, which flushes the event out of the buffer. Go's
                // caller sees that through its pointer to the event.
                if step.op == "pause_workflow"
                    && let (Some(go), Some(rust)) = (&mut event, &outcome.event)
                    && rust.event_id == BUFFERED_EVENT_ID
                {
                    go.event_id = BUFFERED_EVENT_ID;
                }
                differences.compare("event", &event, &outcome.event);
                differences.compare("result", &step.result, &outcome.result);
                if step.op != "new" {
                    differences.compare("next event ID", &step.next, &self.state.next_event_id());
                    differences.compare("size", &step.size, &self.state.approximate_size());
                }
                let clock = self.shard.clock.load(Ordering::Relaxed);
                differences.compare("shard clock", &step.clock, &clock);
            }
            (Some(go), Err(error)) => {
                differences.compare("error", go, &describe(&error));
                // An operation can stop at another point in Go. Its state is not used again.
                self.shard.clock.store(step.clock, Ordering::Relaxed);
            }
            (go, rust) => {
                let rust = rust.err().as_ref().map(describe);
                differences.compare("error", &go.as_ref(), &rust.as_ref());
            }
        }
        differences
    }

    fn close(&mut self, step: &Step, go: &Closed, out: &mut Differences) -> Result<()> {
        let policy = policy(step);
        let (tasks, batches) = if step.op == "close_snapshot" {
            let (snapshot, batches) = self.state.close_transaction_as_snapshot(policy, None)?;
            compare_snapshot(go, &snapshot, out);
            (snapshot.tasks, batches)
        } else {
            let (mutation, batches) = self.state.close_transaction_as_mutation(policy, None)?;
            compare_mutation(go, &mutation, out);
            (mutation.tasks, batches)
        };
        compare_batches(&go.batches, &batches, out);

        // The shard assigns keys.
        let count = tasks.values().map(Vec::len).sum::<usize>();
        out.compare("number of tasks", &go.tasks.len(), &count);
        let mut go_tasks = go.tasks.iter();
        let mut assigned = Vec::new();
        for (category, tasks) in tasks {
            for mut task in tasks {
                let Some(go) = go_tasks.next() else {
                    break;
                };
                out.task(go.category, &go.blob, category, &task);
                task.task_id = self.shard.generate_task_ids(1)?[0];
                if category.category_type == CategoryType::Immediate {
                    task.visibility_time = self.shard.now();
                }
                let key = AssignedKey::new(task.task_id, task.visibility_time);
                out.compare("task key", &go.key, &key);
                assigned.push(task);
            }
        }
        self.state.record_task_keys(&assigned);
        self.state.add_history_size(go.history_size);

        out.compare(
            "update condition",
            &go.expected,
            &self.state.update_condition(),
        );
        compare_records(
            &from_proto(go.record.decode()),
            &round_trip(self.state.to_record())?,
            out,
        );
        Ok(())
    }

    fn apply(&mut self, step: &Step) -> Result<Outcome> {
        let state = &mut self.state;
        Ok(match &step.op[..] {
            "new" => ().into(),
            "started" => state
                .add_workflow_execution_started(
                    &step.required(0),
                    &step.required::<service::StartWorkflowExecutionRequest>(1),
                )?
                .into(),
            "first_task" => state
                .add_first_workflow_task_scheduled(step.message(0), &step.required(1), false)?
                .into(),
            "history_tree" => state.create_history_branch()?.into(),
            "begin" => {
                self.details = step.rest(0);
                self.namespaces = load(&self.details, self.is_global);
                let namespace = Arc::clone(&self.namespaces[0]);
                let flush = state.start_transaction(namespace, self.settings.clone())?;
                self.provide_namespaces();
                i64::from(flush).into()
            }
            "reload" => {
                self.state = MutableState::from_record(
                    Arc::clone(&self.shard) as Arc<dyn Shard>,
                    self.settings.clone(),
                    load(&[step.required(0)], self.is_global).remove(0),
                    round_trip(from_proto(step.required(1)))?,
                    step.i[0],
                )?;
                self.provide_namespaces();
                ().into()
            }
            // Go failed, so there is nothing to compare except the error.
            "close" => {
                state.close_transaction_as_mutation(policy(step), None)?;
                ().into()
            }
            "close_snapshot" => {
                state.close_transaction_as_snapshot(policy(step), None)?;
                ().into()
            }

            "schedule_task" => state
                .add_workflow_task_scheduled(false, step.enumeration(0))?
                .scheduled_event_id
                .into(),
            "schedule_heartbeat" => {
                let original = from_proto_timestamp(step.message(0).as_ref());
                let kind =
                    temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType::Normal;
                state
                    .add_workflow_task_scheduled_as_heartbeat(false, original, kind)?
                    .scheduled_event_id
                    .into()
            }
            "start_task" => {
                let (event, task) = state.add_workflow_task_started(WorkflowTaskStart {
                    scheduled_event_id: step.i[0],
                    request_id: step.text(0),
                    task_queue: step.message(0),
                    identity: step.text(1),
                    worker_control_queue: step.text(2),
                    ..Default::default()
                })?;
                Outcome {
                    event,
                    result: task.started_event_id,
                }
            }
            "complete_task" => {
                let mut task = state.started_workflow_task().expect("started task");
                let limits = WorkflowTaskCompletionLimits {
                    max_reset_points: 2,
                    max_search_attribute_value_size: 2048,
                };
                let request = step.required(0);
                state
                    .add_workflow_task_completed(&mut task, &request, limits)?
                    .into()
            }
            "fail_task" => {
                let mut task = state.started_workflow_task().expect("started task");
                let failure = WorkflowTaskFailure {
                    cause: step.enumeration(0),
                    failure: step.message(0),
                    identity: step.text(0),
                    binary_checksum: step.text(1),
                    ..Default::default()
                };
                state.add_workflow_task_failed(&mut task, failure)?.into()
            }
            "time_out_task" => {
                let mut task = state.started_workflow_task().expect("started task");
                state.add_workflow_task_timed_out(&mut task)?.into()
            }
            "time_out_unstarted_task" => {
                let mut task = state.pending_workflow_task().expect("pending task");
                let event = state.add_workflow_task_schedule_to_start_timeout(&mut task)?;
                event.into()
            }
            "clear_sticky" => {
                let reason = match step.i[0] {
                    0 => StickyClearReason::WorkflowTaskFailure,
                    1 => StickyClearReason::CacheDisabled,
                    _ => StickyClearReason::StateRebuild,
                };
                i64::from(state.clear_sticky_task_queue(reason)).into()
            }
            "set_sticky" => state
                .set_sticky_task_queue(&step.s[0], step.message(0))?
                .into(),

            "signal" => state
                .add_workflow_execution_signaled(step.required(0), step.rest(1))?
                .into(),
            "add_signal_request" => {
                state.add_signal_requested(&step.s[0]);
                ().into()
            }
            "delete_signal_request" => {
                state.delete_signal_requested(&step.s[0]);
                ().into()
            }
            "request_cancel" => state
                .add_workflow_execution_cancel_requested(step.required(0))?
                .into(),
            "terminate" => {
                let (reason, identity) = (&step.s[0], &step.s[1]);
                let remove = step.flag(0);
                let details = step.message(0);
                state
                    .terminate_workflow(reason, details, identity, remove, step.rest(1))?
                    .into()
            }
            "time_out" => state
                .time_out_workflow(step.enumeration(0), String::new())?
                .into(),
            "update_options" => state
                .add_workflow_execution_options_updated(step.required(0), step.rest(1))?
                .into(),
            "pause_workflow" => {
                let attributes = history::WorkflowExecutionPausedEventAttributes {
                    identity: step.text(0),
                    reason: step.text(1),
                    request_id: step.text(2),
                };
                state.add_workflow_execution_paused(attributes)?.into()
            }
            "unpause_workflow" => {
                let attributes = history::WorkflowExecutionUnpausedEventAttributes {
                    identity: step.text(0),
                    reason: step.text(1),
                    request_id: step.text(2),
                };
                state.add_workflow_execution_unpaused(attributes)?.into()
            }
            "admit_update" => state
                .add_workflow_execution_update_admitted(step.required(0), step.enumeration(0))?
                .into(),
            "accept_update" => state
                .add_workflow_execution_update_accepted(
                    &step.s[0],
                    &step.s[1],
                    step.i[0],
                    step.message(0),
                )?
                .into(),
            "complete_update" => state
                .add_workflow_execution_update_completed(step.i[0], step.required(0))?
                .into(),

            "schedule_activity" => {
                let command: command::ScheduleActivityTaskCommandAttributes = step.required(0);
                let attributes = history::ActivityTaskScheduledEventAttributes {
                    workflow_task_completed_event_id: step.i[0],
                    activity_id: command.activity_id,
                    activity_type: command.activity_type,
                    task_queue: command.task_queue,
                    header: command.header,
                    input: command.input,
                    schedule_to_close_timeout: command.schedule_to_close_timeout,
                    schedule_to_start_timeout: command.schedule_to_start_timeout,
                    start_to_close_timeout: command.start_to_close_timeout,
                    heartbeat_timeout: command.heartbeat_timeout,
                    retry_policy: command.retry_policy,
                    use_workflow_build_id: command.use_workflow_build_id,
                    priority: command.priority,
                    session_options: command.session_options,
                };
                state
                    .add_activity_task_scheduled(attributes, step.flag(1))?
                    .into()
            }
            "start_activity" => state
                .add_activity_task_started(ActivityStart {
                    scheduled_event_id: step.i[0],
                    request_id: step.text(0),
                    identity: step.text(1),
                    worker_control_task_queue: step.text(2),
                    started_clock: step.message(0),
                    ..Default::default()
                })?
                .into(),
            "complete_activity" => {
                let request: frontend::RespondActivityTaskCompletedRequest = step.required(0);
                let attributes = history::ActivityTaskCompletedEventAttributes {
                    result: request.result,
                    scheduled_event_id: step.i[0],
                    started_event_id: step.i[1],
                    identity: request.identity,
                    ..Default::default()
                };
                state
                    .add_activity_task_completed(attributes, request.worker_version)?
                    .into()
            }
            "retry_activity" => {
                let failure = step.message(0);
                let retry = state.retry_activity(step.i[0], failure.as_ref())?;
                i64::from(retry as i32).into()
            }
            "fail_activity" => {
                let attributes = history::ActivityTaskFailedEventAttributes {
                    failure: step.message(0),
                    scheduled_event_id: step.i[0],
                    started_event_id: step.i[1],
                    identity: step.text(0),
                    retry_state: i32::try_from(step.i[2]).unwrap(),
                    ..Default::default()
                };
                state.add_activity_task_failed(attributes, None)?.into()
            }
            "time_out_activity" => state
                .add_activity_task_timed_out(
                    step.i[0],
                    step.i[1],
                    step.required(0),
                    step.enumeration(2),
                )?
                .into(),
            "cancel_activity" => state
                .add_activity_task_canceled(
                    step.i[0],
                    step.i[1],
                    step.i[2],
                    step.message(0),
                    step.text(0),
                )?
                .into(),
            "request_cancel_activity" => state
                .add_activity_task_cancel_requested(step.i[0], step.i[1])?
                .into(),
            "activity_attempt_completed" => {
                state.record_last_activity_complete_time(step.i[0])?.into()
            }
            "heartbeat" => {
                let info: pb::ActivityInfo = step.required(0);
                state
                    .update_activity(step.i[0], |activity| {
                        activity.last_heartbeat_details = info.last_heartbeat_details;
                        activity.last_heartbeat_update_time = info.last_heartbeat_update_time;
                    })?
                    .into()
            }
            "pause_activity" => state.pause_activity(&step.s[0], step.required(0))?.into(),
            "reset_activity" => {
                let original = step.message(0);
                let (heartbeats, keep_paused) = (step.flag(0), step.flag(1));
                let jitter = Duration::from_nanos(step.i[2]);
                state
                    .reset_activity(
                        &step.s[0],
                        heartbeats,
                        keep_paused,
                        original.as_ref(),
                        jitter,
                    )?
                    .into()
            }
            "unpause_activity" | "resume_activity" | "unpause_and_reset_activity" => {
                let (id, a, b) = (step.i[0], step.flag(1), step.flag(2));
                let jitter = Duration::from_nanos(step.i[3]);
                match &step.op[..] {
                    "unpause_activity" => state.unpause_activity(id, a, b, jitter)?,
                    "resume_activity" => state.resume_activity(id, a, jitter)?,
                    _ => state.unpause_and_reset_activity(id, a, b, jitter)?,
                }
                ().into()
            }

            "start_timer" => state.add_timer_started(step.i[0], step.required(0))?.into(),
            "fire_timer" => state.add_timer_fired(&step.s[0])?.into(),
            "cancel_timer" => state
                .add_timer_canceled(step.i[0], step.text(0), step.text(1))?
                .into(),

            "start_child" => state
                .add_start_child_workflow_initiated(step.i[0], step.required(0), step.text(0))?
                .into(),
            "child_start_failed" => state
                .add_start_child_workflow_failed(step.i[0], step.enumeration(1), &step.required(0))?
                .into(),
            "child_started" => state
                .add_child_workflow_started(
                    step.i[0],
                    step.required(0),
                    step.message(1),
                    step.message(2),
                    step.message(3),
                )?
                .into(),
            "child_completed" => state
                .add_child_workflow_completed(step.i[0], step.required(0), step.required(1))?
                .into(),
            "child_failed" => state
                .add_child_workflow_failed(step.i[0], step.required(0), step.required(1))?
                .into(),
            "child_canceled" => state
                .add_child_workflow_canceled(step.i[0], step.required(0), step.required(1))?
                .into(),
            "child_timed_out" => state
                .add_child_workflow_timed_out(step.i[0], step.required(0), &step.required(1))?
                .into(),
            "child_terminated" => state
                .add_child_workflow_terminated(step.i[0], step.required(0))?
                .into(),

            "cancel_external" => state
                .add_request_cancel_external_initiated(
                    step.i[0],
                    step.text(0),
                    step.required(0),
                    step.text(1),
                )?
                .into(),
            "external_canceled" => state
                .add_external_workflow_cancel_requested(step.i[0], step.target())?
                .into(),
            "external_cancel_failed" => state
                .add_request_cancel_external_failed(step.i[0], step.target(), step.enumeration(1))?
                .into(),
            "signal_external" => state
                .add_signal_external_initiated(
                    step.i[0],
                    step.text(0),
                    step.required(0),
                    step.text(1),
                )?
                .into(),
            "external_signaled" => state
                .add_external_workflow_signaled(step.i[0], step.target(), step.text(4))?
                .into(),
            "external_signal_failed" => state
                .add_signal_external_failed(
                    step.i[0],
                    step.target(),
                    step.text(4),
                    step.enumeration(1),
                )?
                .into(),

            "record_marker" => state
                .add_marker_recorded(step.i[0], step.required(0))?
                .into(),
            "upsert_search_attributes" => state
                .add_upsert_search_attributes(step.i[0], step.required(0))?
                .into(),
            "modify_properties" => state
                .add_workflow_properties_modified(step.i[0], step.required(0))?
                .into(),
            "complete_workflow" => {
                let command: command::CompleteWorkflowExecutionCommandAttributes = step.required(0);
                let attributes = history::WorkflowExecutionCompletedEventAttributes {
                    result: command.result,
                    workflow_task_completed_event_id: step.i[0],
                    ..Default::default()
                };
                state.add_workflow_execution_completed(attributes)?.into()
            }
            "fail_workflow" => {
                let command: command::FailWorkflowExecutionCommandAttributes = step.required(0);
                let attributes = history::WorkflowExecutionFailedEventAttributes {
                    failure: command.failure,
                    retry_state: i32::try_from(step.i[1]).unwrap(),
                    workflow_task_completed_event_id: step.i[0],
                    ..Default::default()
                };
                state.add_workflow_execution_failed(attributes)?.into()
            }
            "cancel_workflow" => {
                let command: command::CancelWorkflowExecutionCommandAttributes = step.required(0);
                let attributes = history::WorkflowExecutionCanceledEventAttributes {
                    workflow_task_completed_event_id: step.i[0],
                    details: command.details,
                };
                state.add_workflow_execution_canceled(attributes)?.into()
            }
            op => panic!("unknown operation {op}"),
        })
    }
}

fn policy(step: &Step) -> TransactionPolicy {
    if step.flag(0) {
        TransactionPolicy::Passive
    } else {
        TransactionPolicy::Active
    }
}

fn load(details: &[pb::NamespaceDetail], is_global: bool) -> Vec<Arc<Namespace>> {
    let namespace = |detail: &pb::NamespaceDetail| Namespace::new(detail.clone(), is_global, 0);
    details.iter().map(namespace).map(Arc::new).collect()
}

fn compare_info(
    go: &pb::WorkflowExecutionInfo,
    rust: &pb::WorkflowExecutionInfo,
    out: &mut Differences,
) {
    let normalize = |info: &pb::WorkflowExecutionInfo| {
        let mut info = info.clone();
        for batch in &mut info.sub_state_machine_tombstone_batches {
            batch
                .state_machine_tombstones
                .sort_by_cached_key(Message::encode_to_vec);
        }
        info
    };
    if go != rust {
        out.compare("execution info", &normalize(go), &normalize(rust));
    }
}

fn compare_mutation(go: &Closed, rust: &WorkflowMutation, out: &mut Differences) {
    compare_info(&go.info.decode(), &rust.execution_info, out);
    out.blob("execution state", &go.state, &rust.execution_state);
    let go_numbers = (go.next, go.condition, go.version);
    let numbers = (rust.next_event_id, rust.condition, rust.db_record_version);
    out.compare("next event ID, condition, version", &go_numbers, &numbers);
    let checksum = go.checksum.as_ref().map(Blob::decode);
    out.compare("checksum", &checksum, &rust.checksum);

    out.map("activities", &go.activities, &rust.upsert_activity_infos);
    out.map("timers", &go.timers, &rust.upsert_timer_infos);
    out.map("children", &go.children, &rust.upsert_child_execution_infos);
    out.map("cancels", &go.cancels, &rust.upsert_request_cancel_infos);
    out.map("signals", &go.signals, &rust.upsert_signal_infos);
    let requested = &rust.upsert_signal_requested_ids;
    out.compare("signal requests", &go.requested, requested);
    out.compare(
        "deleted activities",
        &go.deleted_activities,
        &rust.delete_activity_infos,
    );
    out.compare(
        "deleted timers",
        &go.deleted_timers,
        &rust.delete_timer_infos,
    );
    out.compare(
        "deleted children",
        &go.deleted_children,
        &rust.delete_child_execution_infos,
    );
    out.compare(
        "deleted cancels",
        &go.deleted_cancels,
        &rust.delete_request_cancel_infos,
    );
    out.compare(
        "deleted signals",
        &go.deleted_signals,
        &rust.delete_signal_infos,
    );
    let requested = &rust.delete_signal_requested_ids;
    out.compare("deleted signal requests", &go.deleted_requested, requested);

    out.blobs("buffered events", &go.buffered, &rust.new_buffered_events);
    out.compare(
        "clear buffer",
        &go.clear_buffered,
        &rust.clear_buffered_events,
    );
    let mut deleted = Vec::new();
    for (category, keys) in &rust.best_effort_delete_tasks {
        deleted.extend(keys.iter().map(|key: &Key| TaskKey {
            category: category.id,
            key: AssignedKey::new(key.task_id, key.fire_time),
        }));
    }
    out.compare("deleted tasks", &go.deleted_tasks, &deleted);
}

fn compare_snapshot(go: &Closed, rust: &WorkflowSnapshot, out: &mut Differences) {
    compare_info(&go.info.decode(), &rust.execution_info, out);
    out.blob("execution state", &go.state, &rust.execution_state);
    let go_numbers = (go.next, go.condition, go.version);
    let numbers = (rust.next_event_id, rust.condition, rust.db_record_version);
    out.compare("next event ID, condition, version", &go_numbers, &numbers);
    let checksum = go.checksum.as_ref().map(Blob::decode);
    out.compare("checksum", &checksum, &rust.checksum);

    out.map("activities", &go.activities, &rust.activity_infos);
    out.map("timers", &go.timers, &rust.timer_infos);
    out.map("children", &go.children, &rust.child_execution_infos);
    out.map("cancels", &go.cancels, &rust.request_cancel_infos);
    out.map("signals", &go.signals, &rust.signal_infos);
    out.compare("signal requests", &go.requested, &rust.signal_requested_ids);
}

fn compare_batches(go: &[Batch], rust: &[WorkflowEvents], out: &mut Differences) {
    out.compare("number of batches", &go.len(), &rust.len());
    for (go, rust) in go.iter().zip(rust) {
        let run = |namespace: &str, workflow: &str, run: &str| [namespace, workflow, run].join("/");
        out.compare(
            "run of a batch",
            &run(&go.namespace_id, &go.workflow_id, &go.run_id),
            &run(&rust.namespace_id, &rust.workflow_id, &rust.run_id),
        );
        let token = go.token.clone().map_or_else(Vec::new, |token| token.0);
        out.compare("branch token", &token, &rust.branch_token);
        let transactions = (rust.prev_transaction_id, rust.transaction_id);
        out.compare(
            "transactions",
            &(go.previous, go.transaction),
            &transactions,
        );
        out.blobs("batch events", &go.events, &rust.events);
    }
}

/// Exercise the persistence codecs on both sides of a reload. The Go record
/// supplies the input and the expected state after subsequent operations.
fn round_trip(mut record: WorkflowMutableState) -> Result<WorkflowMutableState> {
    use temporal_persistence::serialization::{deserialize_stored_events, serialize_events};
    fn column<M: Message + Default + prost::Name>(value: &mut Stored<M>) -> Result<()> {
        let loaded = Stored::from_blob(&value.to_blob()?)?;
        *value = loaded;
        Ok(())
    }
    column(&mut record.execution_info)?;
    column(&mut record.execution_state)?;
    record.activity_infos.values_mut().try_for_each(column)?;
    record.timer_infos.values_mut().try_for_each(column)?;
    record
        .child_execution_infos
        .values_mut()
        .try_for_each(column)?;
    record
        .request_cancel_infos
        .values_mut()
        .try_for_each(column)?;
    record.signal_infos.values_mut().try_for_each(column)?;
    record.buffered_events =
        deserialize_stored_events(&serialize_events(&record.buffered_events)?)?;
    if let Some(checksum) = &mut record.checksum {
        *checksum = temporal_persistence::serialization::decode(
            &temporal_persistence::serialization::encode(checksum),
        )?;
    }
    Ok(record)
}

fn from_proto(record: pb::WorkflowMutableState) -> WorkflowMutableState {
    fn stored<K: Ord, M>(items: BTreeMap<K, M>) -> BTreeMap<K, Stored<M>> {
        let items = items.into_iter();
        items.map(|(key, item)| (key, Stored::new(item))).collect()
    }
    assert!(record.chasm_nodes.is_empty());
    WorkflowMutableState {
        activity_infos: stored(record.activity_infos),
        timer_infos: stored(record.timer_infos),
        child_execution_infos: stored(record.child_execution_infos),
        request_cancel_infos: stored(record.request_cancel_infos),
        signal_infos: stored(record.signal_infos),
        chasm_nodes: BTreeMap::new(),
        signal_requested_ids: record.signal_requested_ids.into_iter().collect(),
        execution_info: Stored::new(record.execution_info.unwrap()),
        execution_state: Stored::new(record.execution_state.unwrap()),
        next_event_id: record.next_event_id,
        buffered_events: record
            .buffered_events
            .into_iter()
            .map(Stored::new)
            .collect(),
        checksum: record.checksum,
    }
}

fn compare_records(go: &WorkflowMutableState, rust: &WorkflowMutableState, out: &mut Differences) {
    compare_info(&go.execution_info, &rust.execution_info, out);
    out.compare(
        "record: execution state",
        &go.execution_state,
        &rust.execution_state,
    );
    out.compare(
        "record: next event ID",
        &go.next_event_id,
        &rust.next_event_id,
    );
    out.compare("record: checksum", &go.checksum, &rust.checksum);
    out.compare(
        "record: activities",
        &go.activity_infos,
        &rust.activity_infos,
    );
    out.compare("record: timers", &go.timer_infos, &rust.timer_infos);
    out.compare(
        "record: children",
        &go.child_execution_infos,
        &rust.child_execution_infos,
    );
    out.compare(
        "record: cancels",
        &go.request_cancel_infos,
        &rust.request_cancel_infos,
    );
    out.compare("record: signals", &go.signal_infos, &rust.signal_infos);
    let requested = &rust.signal_requested_ids;
    out.compare(
        "record: signal requests",
        &go.signal_requested_ids,
        requested,
    );
    out.compare(
        "record: buffered events",
        &go.buffered_events,
        &rust.buffered_events,
    );
}

/// Returns the first step that differs. Later ones would differ as a consequence.
fn replay(case: &Case, panic: &Mutex<String>) -> Option<(usize, Vec<String>)> {
    let mut state = None;
    for (index, step) in case.steps.iter().enumerate() {
        let result = catch_unwind(AssertUnwindSafe(|| {
            state.get_or_insert_with(|| Replay::new(case)).step(step).0
        }));
        let differences = result.unwrap_or_else(|_| vec![panic.lock().unwrap().clone()]);
        if !differences.is_empty() {
            return Some((index, differences));
        }
    }
    None
}

#[test]
#[ignore = "needs the output of the reference program"]
fn mutable_state_matches_go() {
    let path = std::env::var("HISTORY_REFERENCE").expect("HISTORY_REFERENCE");
    let file = BufReader::new(File::open(path).unwrap());
    let last_panic = Arc::new(Mutex::new(String::new()));
    let hook = Arc::clone(&last_panic);
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        *hook.lock().unwrap() = format!("panic: {info}");
    }));

    let (mut cases, mut steps, mut errors) = (0, BTreeMap::<String, usize>::new(), 0);
    let mut mismatches = BTreeMap::<String, usize>::new();
    let mut printed = 0;
    for line in file.lines() {
        let case: Case = serde_json::from_str(&line.unwrap()).unwrap_or_else(|error| {
            // The hook does not print it.
            println!("case {cases}: {error}");
            panic!("invalid output of the reference program");
        });
        cases += 1;
        let mismatch = replay(&case, &last_panic);
        let compared = mismatch.as_ref().map_or(case.steps.len(), |m| m.0 + 1);
        for step in &case.steps[..compared] {
            *steps.entry(step.op.clone()).or_default() += 1;
            errors += usize::from(step.error.is_some());
        }
        let Some((index, differences)) = mismatch else {
            continue;
        };
        let op = &case.steps[index].op;
        let first = differences[0].lines().next().unwrap_or_default();
        let count = mismatches.entry(format!("{op}: {first}")).or_default();
        *count += 1;
        if *count == 1 && printed < PRINTED {
            printed += 1;
            let before: Vec<_> = case.steps[..index].iter().map(|s| &s.op[..]).collect();
            println!("case {} step {index} {op}, after {before:?}", case.seed);
            for difference in differences.iter().take(6) {
                println!("  {difference}");
            }
        }
    }
    std::panic::set_hook(default_hook);

    println!("{cases} cases, {errors} operations failed in both, compared steps: {steps:#?}");
    println!("mismatches: {mismatches:#?}");
    assert!(cases > 0);
    assert!(mismatches.is_empty(), "Go and Rust differ");
}
