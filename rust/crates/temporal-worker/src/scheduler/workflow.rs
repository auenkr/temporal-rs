//! The workflow behind a schedule (`workflow.go`).
//!
//! Runs of this workflow last for months and move between Go and Rust workers, so every command and
//! every recorded value has to be the one that Go would make at the same point. The parts that look
//! odd are there because histories depend on them.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    future::Future as StdFuture,
    mem,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use chrono::{DateTime, Utc};
use prost::{Message, Name};
use prost_types::Timestamp;
use temporal_common::{
    go::Duration,
    metrics::{Handler, defs, tags::Tag},
    payload::{self, ENCODING, encoding},
    timestamp::{from_proto_duration, from_proto_timestamp, to_proto_duration, to_proto_timestamp},
};
use temporal_dynamicconfig::{Collection, gradual, keys};
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payload, Payloads, RetryPolicy, SearchAttributes, WorkflowExecution},
        enums::v1::{
            ScheduleOverlapPolicy as Policy, WorkflowExecutionStatus as Status,
            WorkflowIdReusePolicy,
        },
        schedule::v1::{
            Schedule, ScheduleAction, ScheduleActionResult, ScheduleInfo, ScheduleListInfo,
            SchedulePatch, SchedulePolicies, ScheduleSpec, ScheduleState, schedule_action::Action,
        },
        workflow::v1::NewWorkflowExecutionInfo,
        workflowservice::v1::{
            ListScheduleMatchingTimesRequest, ListScheduleMatchingTimesResponse,
            StartWorkflowExecutionRequest,
        },
    },
    server::api::schedule::v1::{
        BufferedStart, CancelWorkflowRequest, DescribeResponse, FullUpdateRequest, InternalState,
        StartScheduleArgs, StartWorkflowRequest, StartWorkflowResponse, TerminateWorkflowRequest,
        WatchWorkflowRequest, WatchWorkflowResponse, watch_workflow_response::ResultFailure,
    },
};
use temporal_schedule::{CompiledSpec, SPEC_LIMIT_HIT, SpecBuilder};
use temporal_searchattribute::sadefs;
use temporal_workflow::{
    ActivityOptions, Context, ContinueAsNew, Error, Exit, Future, LocalActivityOptions, Registry,
    Selector, WorkflowResult,
    value::{self, DecodeError},
};

use super::{
    activities::{
        self, CANCEL_WORKFLOW, MIGRATE_SCHEDULE, RATE_LIMITED, RateLimitedDetails, START_TO_CLOSE,
        START_WORKFLOW, TERMINATE_WORKFLOW, WATCH_WORKFLOW,
    },
    add_start, can_take_scheduled_action, determine_version_transition, migration,
    next_times::{NextTime, NextTimes, Search},
    process_buffer, record_action, resolve_policy,
    time::{GoTime, ZERO, add, rfc3339, sub, time_value},
    tweakables::Tweakables,
    version,
};

pub const WORKFLOW_TYPE: &str = "temporal-sys-scheduler-workflow";
pub(super) const MEMO_INFO: &str = "ScheduleInfo";

const SIGNAL_UPDATE: &str = "update";
const SIGNAL_PATCH: &str = "patch";
const SIGNAL_REFRESH: &str = "refresh";
const SIGNAL_FORCE_CONTINUE_AS_NEW: &str = "force-continue-as-new";
const SIGNAL_MIGRATE: &str = "migrate-to-chasm";
const QUERY_DESCRIBE: &str = "describe";
const QUERY_LIST_MATCHING_TIMES: &str = "listMatchingTimes";

const INITIAL_CONFLICT_TOKEN: i64 = 1;
const MAX_MATCHING_TIMES: usize = 1000;
const UUID_BATCH: usize = 10;
/// No real history gets this long.
const IMPOSSIBLE_HISTORY_LENGTH: i64 = 1_000_000;
const ALREADY_STARTED: &str = "serviceerror.WorkflowExecutionAlreadyStarted";

/// The dynamic configuration of the schedules in a namespace.
#[derive(Clone)]
pub struct Settings {
    config: Arc<Collection>,
    pub(super) namespace: String,
}

impl Default for Settings {
    /// Has the default of every setting.
    fn default() -> Self {
        Self::new(Collection::noop(), "")
    }
}

impl Settings {
    pub fn new(config: Arc<Collection>, namespace: impl Into<String>) -> Self {
        let namespace = namespace.into();
        Self { config, namespace }
    }

    fn version_ceiling(&self) -> i64 {
        keys::SCHEDULER_V1_VERSION_CEILING
            .get(&self.config)
            .value(&self.namespace)
    }

    fn version_override(&self) -> i64 {
        keys::SCHEDULER_V1_VERSION_OVERRIDE
            .get(&self.config)
            .value(&self.namespace)
    }

    pub(super) fn migration_enabled(&self) -> bool {
        keys::ENABLE_CHASM_SCHEDULER_MIGRATION
            .get(&self.config)
            .value(&self.namespace)
    }

    /// Whether the rollout of the CHASM scheduler has reached this schedule. The workflow and the
    /// activity have to agree on this.
    pub(super) fn migration_selected(&self, schedule_id: &str) -> bool {
        let key = format!("{}\0{schedule_id}", self.namespace);
        let percent = keys::CHASM_SCHEDULER_MIGRATION_ROLLOUT_PERCENT
            .get(&self.config)
            .value(&self.namespace);
        self.migration_enabled() && gradual::rollout_accepts(key.as_bytes(), percent)
    }

    pub(super) fn migrate_with_running_workflows(&self) -> bool {
        keys::ENABLE_CHASM_SCHEDULER_MIGRATION_WITH_RUNNING_WORKFLOWS
            .get(&self.config)
            .value(&self.namespace)
    }

    pub(super) fn blob_size_limit(&self) -> i64 {
        keys::BLOB_SIZE_LIMIT_ERROR
            .get(&self.config)
            .value(&self.namespace)
    }

    pub(super) fn local_activity_sleep_limit(&self) -> Duration {
        keys::SCHEDULER_LOCAL_ACTIVITY_SLEEP_LIMIT
            .get(&self.config)
            .value(&self.namespace)
    }
}

/// Registers the workflow. The builder can be shared by all namespaces.
pub fn register_workflow(
    registry: &mut Registry,
    settings: Settings,
    specs: Arc<SpecBuilder>,
    metrics: &Handler,
) {
    let metrics = metrics.clone();
    registry.workflow(WORKFLOW_TYPE, move |context, input| {
        let (settings, specs, metrics) = (settings.clone(), specs.clone(), metrics.clone());
        async move {
            let args = value::to_message(value::first(input.as_ref())).map_err(|error| {
                let message = format!(
                    "unable to decode the workflow function input payload with error: {error}, \
                     function name: {WORKFLOW_TYPE}"
                );
                Error::application(message, "", false)
            })?;
            let scheduler = Scheduler::new(context, args, settings, specs, &metrics);
            // The futures of a long workflow are too large to be moved around.
            Box::pin(scheduler.run()).await
        }
    });
}

fn lock(core: &Mutex<Core>) -> MutexGuard<'_, Core> {
    core.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What queries can see.
#[derive(Default)]
struct Core {
    spec: ScheduleSpec,
    action: ScheduleAction,
    policies: SchedulePolicies,
    schedule_state: ScheduleState,
    info: ScheduleInfo,
    state: InternalState,
    tweakables: Tweakables,
    /// Nothing if the spec is invalid.
    compiled: Option<CompiledSpec>,
    next_times: NextTimes,
    /// Random IDs that are recorded already.
    uuids: VecDeque<String>,
}

/// Which action times to list.
struct Upcoming {
    after: DateTime<Utc>,
    count: i64,
    not_before: DateTime<Utc>,
}

impl Upcoming {
    fn collect(
        self,
        mut next: impl FnMut(DateTime<Utc>) -> Option<DateTime<Utc>>,
    ) -> Vec<Timestamp> {
        let count = usize::try_from(self.count).unwrap_or(0);
        let mut times = Vec::new();
        let mut time = self.after;
        while times.len() < count {
            let Some(next) = next(time) else { break };
            time = next;
            if time >= self.not_before {
                times.push(to_proto_timestamp(time));
            }
        }
        times
    }
}

impl Core {
    fn new(args: StartScheduleArgs, tweakables: Tweakables) -> Self {
        let mut core = Self {
            info: args.info.unwrap_or_default(),
            state: args.state.unwrap_or_default(),
            tweakables,
            ..Default::default()
        };
        core.set_schedule(args.schedule.unwrap_or_default());
        core
    }

    fn set_schedule(&mut self, schedule: Schedule) {
        self.spec = schedule.spec.unwrap_or_default();
        self.action = schedule.action.unwrap_or_default();
        self.policies = schedule.policies.unwrap_or_default();
        self.schedule_state = schedule.state.unwrap_or_default();
    }

    /// Sets the defaults early, so that they show.
    fn set_defaults(&mut self) {
        self.policies.overlap_policy = self.resolve_policy(Policy::Unspecified.into());
        self.policies.catchup_window = Some(to_proto_duration(self.catchup_window()));
    }

    fn schedule(&self) -> Schedule {
        Schedule {
            spec: Some(self.spec.clone()),
            action: Some(self.action.clone()),
            policies: Some(self.policies.clone()),
            state: Some(self.schedule_state.clone()),
        }
    }

    /// The arguments of the next run.
    fn to_args(&self) -> StartScheduleArgs {
        StartScheduleArgs {
            schedule: Some(self.schedule()),
            info: Some(self.info.clone()),
            initial_patch: None,
            state: Some(self.state.clone()),
        }
    }

    #[allow(deprecated)] // The server still fills in the error of the spec.
    fn compile(&mut self, specs: &SpecBuilder) -> Result<(), String> {
        self.next_times = NextTimes::default();
        let result = specs.compile(&self.spec).map_err(|error| error.to_string());
        self.info.invalid_schedule_error = result.as_ref().err().cloned().unwrap_or_default();
        result
            .map(|spec| self.compiled = Some(spec))
            .inspect_err(|_| self.compiled = None)
    }

    fn has(&self, version: i64) -> bool {
        self.tweakables.version >= version
    }

    fn start_workflow(&self) -> Option<&NewWorkflowExecutionInfo> {
        self.action
            .action
            .as_ref()
            .map(|Action::StartWorkflow(start)| start)
    }

    fn catchup_window(&self) -> Duration {
        match &self.policies.catchup_window {
            None => self.tweakables.default_catchup_window,
            window => from_proto_duration(window.as_ref()).max(self.tweakables.min_catchup_window),
        }
    }

    fn resolve_policy(&self, policy: i32) -> i32 {
        resolve_policy(policy, self.policies.overlap_policy)
    }

    fn jitter_seed(&self) -> String {
        if self.has(version::NEW_CACHE_AND_JITTER) {
            format!("{}-{}", self.state.namespace_id, self.state.schedule_id)
        } else {
            String::new()
        }
    }

    fn can_take_action(&mut self, manual: bool, consume: bool) -> bool {
        can_take_scheduled_action(&mut self.schedule_state, &mut self.state, manual, consume)
    }

    fn changed(&mut self) {
        self.state.conflict_token = self.state.conflict_token.wrapping_add(1);
    }

    fn pause(&mut self, paused: bool, notes: String) {
        self.schedule_state.paused = paused;
        self.schedule_state.notes = notes;
        self.changed();
    }

    fn has_more_allow_all_backfills(&self) -> bool {
        let first = self.state.ongoing_backfills.first();
        first.is_some_and(|b| self.resolve_policy(b.overlap_policy) == Policy::AllowAll as i32)
    }

    /// When the schedule was last created, changed or had an action.
    fn last_event(&self) -> DateTime<Utc> {
        let last_action = self.info.recent_actions.last();
        let last_action = last_action.map(|a| from_proto_timestamp(a.actual_time.as_ref()));
        last_action
            .unwrap_or(ZERO)
            .max(from_proto_timestamp(self.info.create_time.as_ref()))
            .max(from_proto_timestamp(self.info.update_time.as_ref()))
    }

    /// When a schedule ends that has nothing left to do.
    fn retention_expiration(
        &mut self,
        next_wakeup: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        let retention = self.tweakables.retention_time;
        let needed = retention.is_zero()
            || self.schedule_state.paused
            || (next_wakeup.is_some() && self.can_take_action(false, false))
            || self.has_more_allow_all_backfills();
        (!needed).then(|| add(self.last_event(), retention))
    }

    fn upcoming(&self, count: i64) -> Upcoming {
        let mut upcoming = Upcoming {
            after: time_value(self.state.last_processed_time.as_ref()),
            count,
            not_before: DateTime::<Utc>::MIN_UTC,
        };
        if self.has(version::ACCURATE_FUTURE_ACTION_TIMES) {
            upcoming.not_before = from_proto_timestamp(self.info.update_time.as_ref());
            if self.schedule_state.limited_actions {
                upcoming.count = count.min(self.schedule_state.remaining_actions);
            }
        }
        upcoming
    }

    /// The next time without recording anything, for queries.
    fn peek(&self, after: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, &'static str> {
        let Some(spec) = &self.compiled else {
            return Ok(None);
        };
        let next = spec.next_time(&self.jitter_seed(), after);
        let next = next.map_err(|_| SPEC_LIMIT_HIT)?;
        Ok(next.times.map(|(_, next)| next))
    }

    fn describe(&self) -> DescribeResponse {
        let upcoming = self.upcoming(self.tweakables.future_action_count);
        DescribeResponse {
            schedule: Some(self.schedule()),
            info: Some(ScheduleInfo {
                future_action_times: upcoming.collect(|after| self.peek(after).ok().flatten()),
                buffer_size: self.state.buffered_starts.len() as i64,
                ..self.info.clone()
            }),
            conflict_token: self.state.conflict_token,
        }
    }

    #[allow(deprecated)]
    fn list_matching_times(
        &self,
        request: &ListScheduleMatchingTimesRequest,
    ) -> Result<ListScheduleMatchingTimesResponse, String> {
        if request.start_time.is_none() || request.end_time.is_none() {
            return Err("missing or invalid query".to_owned());
        }
        if self.compiled.is_none() {
            let error = &self.info.invalid_schedule_error;
            return Err(format!("invalid schedule: {error}"));
        }
        let end = time_value(request.end_time.as_ref());
        let mut times = Vec::new();
        let mut time = time_value(request.start_time.as_ref());
        while times.len() < MAX_MATCHING_TIMES {
            match self.peek(time)? {
                Some(next) if next <= end => time = next,
                _ => break,
            }
            times.push(to_proto_timestamp(time));
        }
        Ok(ListScheduleMatchingTimesResponse { start_time: times })
    }

    /// What lists of schedules show.
    fn list_info(&self, future_action_times: Vec<Timestamp>) -> ScheduleListInfo {
        let mut spec = self.spec.clone();
        spec.timezone_data = Default::default();
        if self.has(version::LIMIT_MEMO_SPEC_SIZE) {
            let limit = usize::try_from(self.tweakables.spec_field_length_limit).unwrap_or(0);
            spec.exclude_structured_calendar.truncate(limit);
            spec.interval.truncate(limit);
            spec.structured_calendar.truncate(limit);
        }
        let recent = &self.info.recent_actions;
        let shown = usize::try_from(self.tweakables.recent_action_count_for_list).unwrap_or(0);
        ScheduleListInfo {
            spec: Some(spec),
            workflow_type: self.start_workflow().and_then(|s| s.workflow_type.clone()),
            notes: self.schedule_state.notes.clone(),
            paused: self.schedule_state.paused,
            recent_actions: recent[recent.len().saturating_sub(shown)..].to_vec(),
            future_action_times,
            // Only the CHASM scheduler has a size to show.
            state_size_bytes: 0,
        }
    }
}

/// `GetListInfoFromStartArgs`: the memo of a schedule that is about to be created.
pub fn list_info(
    args: StartScheduleArgs,
    now: DateTime<Utc>,
    specs: &SpecBuilder,
    version_ceiling: i64,
    version_override: i64,
) -> ScheduleListInfo {
    let mut tweakables = Tweakables::current();
    let current = tweakables.version;
    (tweakables.version, _) =
        determine_version_transition(current, 0, version_ceiling, version_override);
    let mut core = Core::new(args, tweakables);
    core.set_defaults();
    // The error shows only in the description.
    let _ = core.compile(specs);
    core.state.last_processed_time = Some(to_proto_timestamp(now));
    let upcoming = core.upcoming(core.tweakables.future_action_count_for_list);
    core.list_info(upcoming.collect(|after| core.peek(after).ok().flatten()))
}

/// A signal without a value changes nothing.
fn optional<T: Message + Name + Default>(
    input: Option<&Payloads>,
) -> Result<Option<T>, DecodeError> {
    let nil = |payload: &&Payload| {
        let encoding = payload.metadata.get(ENCODING);
        encoding.is_some_and(|encoding| encoding[..] == *encoding::NIL.as_bytes())
    };
    match value::first(input).filter(|payload| !nil(payload)) {
        Some(payload) => value::to_message(Some(payload)).map(Some),
        None => Ok(None),
    }
}

fn ignored(_: Option<&Payloads>) -> Result<(), DecodeError> {
    Ok(())
}

/// Go decodes a value into an `any` and encodes that, so it loses the type that the metadata of a
/// search attribute can have.
fn encode_again(payload: &Payload) -> Result<Payload, DecodeError> {
    fn as_go(json: &mut serde_json::Value) {
        match json {
            serde_json::Value::Number(number) => {
                let float = number.as_f64().and_then(serde_json::Number::from_f64);
                if let Some(float) = float {
                    *number = float;
                }
            }
            serde_json::Value::Array(values) => values.iter_mut().for_each(as_go),
            serde_json::Value::Object(fields) => fields.values_mut().for_each(as_go),
            _ => {}
        }
    }
    let encoding = payload.metadata.get(ENCODING);
    if encoding.is_some_and(|encoding| encoding[..] == *encoding::BINARY.as_bytes()) {
        return Ok(payload::from_bytes(payload.data.to_vec()));
    }
    let mut json: serde_json::Value = value::from_json(Some(payload))?;
    as_go(&mut json);
    Ok(match json {
        serde_json::Value::Null => payload::nil(),
        json => value::json(&json),
    })
}

fn default_local_options() -> LocalActivityOptions {
    LocalActivityOptions {
        // The start of a workflow has another one.
        schedule_to_close: Duration::HOUR,
        start_to_close: START_TO_CLOSE,
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::SECOND)),
            maximum_interval: Some(to_proto_duration(Duration::MINUTE)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn watch_request(execution: &WorkflowExecution, long_poll: bool) -> WatchWorkflowRequest {
    WatchWorkflowRequest {
        // Without a run ID, to get the latest run.
        execution: Some(WorkflowExecution {
            workflow_id: execution.workflow_id.clone(),
            ..Default::default()
        }),
        first_execution_run_id: execution.run_id.clone(),
        long_poll,
    }
}

/// Whether the next start had to wait for a workflow that closed at `closed`. A refresh can find
/// that out long after, when a later start is there that was not due yet.
fn has_waited(next: &BufferedStart, closed: Option<Timestamp>) -> bool {
    let after =
        |time: Timestamp| from_proto_timestamp(closed.as_ref()) > from_proto_timestamp(Some(&time));
    closed.is_some()
        && after(next.actual_time.unwrap_or_default())
        && next.desired_time.is_none_or(after)
}

struct Scheduler {
    context: Context,
    /// Lies in `shared` while the workflow waits.
    core: Core,
    shared: Arc<Mutex<Core>>,
    settings: Settings,
    specs: Arc<SpecBuilder>,
    metrics: Handler,
    /// The workflow that a long poll watches.
    watching: Option<(String, Future)>,
    timer: Option<(Future, DateTime<Utc>)>,
    pending_patch: Option<SchedulePatch>,
    pending_update: Option<FullUpdateRequest>,
    force_continue_as_new: bool,
}

/// Logs unless the workflow replays.
macro_rules! log {
    ($scheduler:expr, $level:ident, $($message:tt)+) => {
        if !$scheduler.context.is_replaying() {
            tracing::$level!(
                namespace = $scheduler.core.state.namespace,
                schedule_id = $scheduler.core.state.schedule_id,
                $($message)+
            );
        }
    };
}

impl Scheduler {
    fn new(
        context: Context,
        mut args: StartScheduleArgs,
        settings: Settings,
        specs: Arc<SpecBuilder>,
        metrics: &Handler,
    ) -> Self {
        let pending_patch = args.initial_patch.take();
        let core = Core::new(args, Tweakables::default());
        let metrics = metrics.with_tags(&[
            Tag::new("namespace", core.state.namespace.clone()),
            Tag::new("client_name", "temporal_go"),
            Tag::new("worker_type", "WorkflowWorker"),
            Tag::new("workflow_type", WORKFLOW_TYPE),
            Tag::new("activity_type", "none"),
            Tag::new("task_queue", context.info().task_queue),
            Tag::new("scheduler_backend", "legacy"),
        ]);
        Self {
            context,
            core,
            shared: Arc::default(),
            settings,
            specs,
            metrics,
            watching: None,
            timer: None,
            pending_patch,
            pending_update: None,
            force_continue_as_new: false,
        }
    }

    /// Lets queries see the state while the workflow waits.
    async fn wait<T>(&mut self, future: impl StdFuture<Output = T>) -> T {
        let core = mem::take(&mut self.core);
        *lock(&self.shared) = core;
        let result = future.await;
        self.core = mem::take(&mut *lock(&self.shared));
        result
    }

    fn metrics(&self) -> Handler {
        if self.context.is_replaying() {
            Handler::noop()
        } else {
            self.metrics.clone()
        }
    }

    fn migration_metrics(&self) -> Handler {
        self.metrics()
            .with_tags(&[Tag::new("schedule_migration_direction", "to_chasm")])
    }

    fn now(&self) -> DateTime<Utc> {
        self.context.now()
    }

    fn set_query_handlers(&self) {
        let core = self.shared.clone();
        self.context.set_query_handler(QUERY_DESCRIBE, move |_| {
            Ok(value::single(value::message(&lock(&core).describe())))
        });
        let core = self.shared.clone();
        self.context
            .set_query_handler(QUERY_LIST_MATCHING_TIMES, move |input| {
                let request: ListScheduleMatchingTimesRequest =
                    value::to_message(value::first(input)).map_err(|error| {
                        format!(
                            "unable to decode the input for queryType: \
                             {QUERY_LIST_MATCHING_TIMES}, with error: {error}"
                        )
                    })?;
                let times = lock(&core).list_matching_times(&request)?;
                Ok(value::single(value::message(&times)))
            });
    }

    async fn run(mut self) -> WorkflowResult {
        let result = self.run_loop().await;
        // A closed workflow can be queried too.
        *lock(&self.shared) = self.core;
        result
    }

    async fn run_loop(&mut self) -> WorkflowResult {
        self.update_tweakables();
        self.core.set_defaults();
        self.compile_spec();
        self.set_query_handlers();

        if self.core.state.last_processed_time.is_none() {
            log!(
                self,
                info,
                spec = ?self.core.spec,
                policies = ?self.core.policies,
                "Starting schedule"
            );
            let now = Some(to_proto_timestamp(self.now()));
            self.core.state.last_processed_time = now;
            self.core.state.conflict_token = INITIAL_CONFLICT_TOKEN;
            self.core.info.create_time = now;
            self.record_action_payload_size();
        }

        let mut iterations = self.core.tweakables.iterations_before_continue_as_new;
        loop {
            let info = self.context.info();
            let mut end_run =
                info.history_length >= IMPOSSIBLE_HISTORY_LENGTH || self.force_continue_as_new;
            if self.core.tweakables.iterations_before_continue_as_new > 0 {
                end_run |= iterations <= 0;
                iterations -= 1;
            } else {
                end_run |= info.continue_as_new_suggested;
            }
            // Signals that arrived already are handled first.
            if end_run && self.pending_update.is_none() && self.pending_patch.is_none() {
                break;
            }

            let next_wakeup = self.process_time_and_signals();
            if self.migrate().await {
                return Ok(None);
            }
            self.process_backfills();
            while self.process_buffer().await {}
            self.update_memo_and_search_attributes();

            let now = self.now();
            if let Some(expiration) = self.core.retention_expiration(next_wakeup)
                && expiration <= now
            {
                return Ok(None);
            }
            if end_run
                && self.pending_update.is_none()
                && self.pending_patch.is_none()
                && self.core.has(version::CAN_AFTER_SIGNALS)
            {
                break;
            }
            self.sleep(next_wakeup).await;
            self.update_tweakables();
        }

        // The server cancels the watcher.
        log!(self, debug, "Schedule doing continue-as-new");
        Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
            workflow_type: WORKFLOW_TYPE.to_owned(),
            input: Some(value::single(value::message(&self.core.to_args()))),
            ..Default::default()
        })))
    }

    /// Takes the actions since the last time, then the signals. Returns when the next action is due.
    fn process_time_and_signals(&mut self) -> Option<DateTime<Utc>> {
        let unspecified = Policy::Unspecified.into();
        let from = time_value(self.core.state.last_processed_time.as_ref());
        let mut to = self.now();
        if to < from {
            // The time of the next run can be behind that of this one.
            log!(self, warn, %from, %to, "Time went backwards");
            to = from;
        }
        let (mut next_wakeup, last_action) =
            self.process_time_range(from, to, unspecified, false, None);
        let processed = if self.core.has(version::USE_LAST_ACTION) {
            last_action
        } else {
            to
        };
        self.core.state.last_processed_time = Some(to_proto_timestamp(processed));

        if let Some(patch) = self.pending_patch.take() {
            self.process_patch(patch);
        }
        if let Some(update) = self.pending_update.take() {
            self.process_update(update);
            let from = from_proto_timestamp(self.core.state.last_processed_time.as_ref());
            (next_wakeup, _) = self.process_time_range(from, to, unspecified, false, None);
        }
        next_wakeup
    }

    /// Hands the schedule over to the CHASM scheduler if it is time to. Returns whether this
    /// workflow is no longer needed.
    async fn migrate(&mut self) -> bool {
        let selected = self.core.tweakables.enable_chasm_migration;
        if self.core.has(version::MIGRATION_HANDOFF_FIXES) {
            if selected && !self.core.state.pending_migration && self.core.state.need_refresh {
                self.refresh_workflows().await;
            }
            if self.core.state.pending_migration && !selected {
                // The migration was switched off again.
                self.core.state.pending_migration = false;
            }
        }
        if selected
            && (self.core.tweakables.migrate_with_running_workflows
                || self.core.info.running_workflows.is_empty())
        {
            self.core.state.pending_migration = true;
        }
        if !self.core.state.pending_migration {
            return false;
        }
        if !self.core.has(version::TRIGGER_IMMEDIATELY_TIMESTAMP) {
            // Older workers could not replay it. It stays pending until the ceiling is lifted.
            log!(
                self,
                debug,
                "deferring schedule migration to CHASM: recorded version is clamped below \
                 migration support"
            );
            return false;
        }
        let Err(error) = self.execute_migration().await else {
            log!(self, info, "schedule migration to CHASM succeeded");
            defs::SCHEDULE_MIGRATION_COMPLETED
                .with(&self.migration_metrics())
                .record(1);
            return true;
        };
        let reason = error.application_info().map_or("", |info| &info.r#type);
        if [
            activities::DEFERRED_BACKFILL,
            activities::DEFERRED_RUNNING_WORKFLOWS,
        ]
        .contains(&reason)
        {
            log!(self, info, reason, "schedule migration to CHASM deferred");
            defs::SCHEDULE_MIGRATION_DEFERRED
                .with(&self.migration_metrics())
                .record(1);
        } else {
            log!(self, error, %error, "schedule migration to CHASM failed");
            defs::SCHEDULE_MIGRATION_FAILED
                .with(&self.migration_metrics())
                .record(1);
        }
        false
    }

    async fn execute_migration(&mut self) -> Result<(), Error> {
        log!(self, info, "schedule migration to CHASM started");
        defs::SCHEDULE_MIGRATION_STARTED
            .with(&self.migration_metrics())
            .record(1);
        let info = self.context.info();
        let request = migration::request(
            self.core.schedule(),
            &self.core.info,
            &self.core.state,
            &info.search_attributes.unwrap_or_default().indexed_fields,
            &info.memo.unwrap_or_default().fields,
            self.now(),
        );
        let options = LocalActivityOptions {
            schedule_to_close: Duration::from_mins(10),
            start_to_close: START_TO_CLOSE,
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        self.local_activity(options, MIGRATE_SCHEDULE, &request)
            .await
            .map(|_| ())
    }

    fn compile_spec(&mut self) {
        if let Err(error) = self.core.compile(&self.specs) {
            log!(self, error, error, "Invalid schedule");
        }
    }

    // Times

    /// The first action after `after`. `base` is where a series starts that is asked for.
    fn next_time(&mut self, base: Option<DateTime<Utc>>, after: DateTime<Utc>) -> NextTime {
        let metrics = self.metrics();
        let jitter_seed = self.core.jitter_seed();
        let search = Search {
            spec: self.core.compiled.as_ref()?,
            jitter_seed: &jitter_seed,
            version: self.core.tweakables.version,
            cache_size: self.core.tweakables.next_time_cache_v2_size,
            metrics: &metrics,
        };
        let times = &mut self.core.next_times;
        match base {
            Some(base) => times.next_from(&self.context, &search, base, after),
            None => times.next(&self.context, &search, after),
        }
    }

    /// Buffers the actions after `start` until `end`, at most as many as `limit` has left. Returns
    /// the time of the first one that is not buffered, and of the last one that is.
    fn process_time_range(
        &mut self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        policy: i32,
        manual: bool,
        mut limit: Option<&mut i64>,
    ) -> (Option<DateTime<Utc>>, DateTime<Utc>) {
        if self.core.compiled.is_none() {
            return (None, end);
        }
        let actual = |next: NextTime| next.map(|(_, actual)| actual);
        let window = self.core.catchup_window();
        let batched = self.core.has(version::BATCH_AND_CACHE_TIME_QUERIES);
        if batched && !self.core.can_take_action(manual, false) {
            // The time while the schedule is paused is over and done with.
            return (actual(self.next_time(None, end)), end);
        }
        let mut last_action = start;
        let mut latency_recorded = false;
        let mut next = self.next_time(None, start);
        while let Some((nominal, time)) = next.filter(|(_, time)| *time <= end) {
            if self.is_due(time, end, window, manual, &mut latency_recorded) {
                self.add_start(nominal, time, policy, manual);
                last_action = time;
                if let Some(limit) = &mut limit {
                    **limit -= 1;
                    if **limit <= 0 {
                        break;
                    }
                }
            }
            next = self.next_time(None, time);
        }
        (actual(next), last_action)
    }

    /// Whether to take an action whose time has come.
    fn is_due(
        &mut self,
        time: DateTime<Utc>,
        now: DateTime<Utc>,
        window: Duration,
        manual: bool,
        latency_recorded: &mut bool,
    ) -> bool {
        if !self.core.has(version::BATCH_AND_CACHE_TIME_QUERIES)
            && !self.core.can_take_action(manual, false)
        {
            return false;
        }
        if manual {
            return true;
        }
        // After an update, the times since the last action are gone through again.
        if from_proto_timestamp(self.core.info.update_time.as_ref()) > time {
            return false;
        }
        let late = sub(now, time);
        // Only for the first one, as catching up would distort it.
        if !mem::replace(latency_recorded, true) {
            defs::SCHEDULE_GENERATE_LATENCY
                .with(&self.metrics())
                .record(late);
        }
        if late > window {
            log!(self, warn, %now, %time, "Schedule missed catchup window");
            let tags = [
                Tag::new("reason", "not_buffered"),
                Tag::new("action_running", "none"),
            ];
            defs::SCHEDULE_MISSED_CATCHUP_WINDOW
                .with(&self.metrics())
                .record_with(1, &tags);
            self.core.info.missed_catchup_window += 1;
            return false;
        }
        true
    }

    fn process_backfills(&mut self) {
        let mut limit = self.core.tweakables.backfills_per_iteration;
        // The other half of the buffer is for the schedule itself.
        let room = self.core.tweakables.max_buffer_size / 2;
        while limit > 0 && (self.core.state.buffered_starts.len() as i64) < room {
            let Some(backfill) = self.core.state.ongoing_backfills.first() else {
                break;
            };
            let policy = backfill.overlap_policy;
            let start = time_value(backfill.start_time.as_ref());
            let end = time_value(backfill.end_time.as_ref());
            let (next, _) = self.process_time_range(start, end, policy, true, Some(&mut limit));
            let backfills = &mut self.core.state.ongoing_backfills;
            match next {
                Some(next) if next <= end => {
                    backfills[0].start_time = Some(to_proto_timestamp(next));
                }
                _ => {
                    backfills.remove(0);
                }
            }
        }
    }

    // Signals

    fn process_patch(&mut self, patch: SchedulePatch) {
        log!(self, debug, "Schedule patch");
        if let Some(trigger) = patch.trigger_immediately {
            let mut time = self.now();
            if self.core.has(version::TRIGGER_IMMEDIATELY_TIMESTAMP) {
                let requested = time_value(trigger.scheduled_time.as_ref());
                if requested != ZERO {
                    time = requested;
                }
            }
            self.add_start(time, time, trigger.overlap_policy, true);
        }
        for mut backfill in patch.backfill_request {
            let mut start = time_value(backfill.start_time.as_ref());
            if self.core.has(version::INCLUSIVE_BACKFILL_START_TIME) {
                // The start of a range of times is not in it.
                start = add(start, -Duration::MILLISECOND);
                backfill.start_time = Some(to_proto_timestamp(start));
            }
            if !self.core.has(version::INCREMENTAL_BACKFILL) {
                let end = time_value(backfill.end_time.as_ref());
                self.process_time_range(start, end, backfill.overlap_policy, true, None);
            } else if self.core.state.ongoing_backfills.len() as i64
                >= self.core.tweakables.max_buffer_size
            {
                log!(self, warn, "Buffer overrun for backfill requests");
                defs::SCHEDULE_BUFFER_OVERRUNS
                    .with(&self.metrics())
                    .record(1);
                self.core.info.buffer_dropped += 1;
            } else {
                self.core.state.ongoing_backfills.push(backfill);
            }
        }
        if !patch.pause.is_empty() {
            self.core.pause(true, patch.pause);
        }
        if !patch.unpause.is_empty() {
            self.core.pause(false, patch.unpause);
        }
    }

    fn process_update(&mut self, update: FullUpdateRequest) {
        if ![0, self.core.state.conflict_token].contains(&update.conflict_token) {
            log!(self, warn, "Update conflicted with concurrent change");
            return;
        }
        log!(self, debug, "Schedule update");
        self.core.set_schedule(update.schedule.unwrap_or_default());
        self.core.set_defaults();
        self.compile_spec();
        if self.core.has(version::UPDATE_FROM_PREVIOUS)
            && let Some(attributes) = update.search_attributes
        {
            self.update_custom_search_attributes(attributes.indexed_fields);
        }
        self.record_action_payload_size();
        if self.core.has(version::UPDATE_FROM_PREVIOUS) && !self.core.has(version::USE_LAST_ACTION)
        {
            // Goes through the times since the last action again. With jitter, some of them may be
            // after now although their nominal time is not. Later versions always do that.
            self.core.state.last_processed_time = Some(to_proto_timestamp(self.core.last_event()));
        }
        self.core.info.update_time = Some(to_proto_timestamp(self.now()));
        self.core.changed();
    }

    /// Waits until the next action is due, a signal arrives, or a watched workflow closes.
    async fn sleep(&mut self, next_wakeup: Option<DateTime<Utc>>) {
        let context = self.context.clone();
        let mut selector = Selector::new();
        let updates = context.signal_channel(SIGNAL_UPDATE, optional::<FullUpdateRequest>);
        let update = selector.add_receive(&updates);
        let patches = context.signal_channel(SIGNAL_PATCH, optional::<SchedulePatch>);
        let patch = selector.add_receive(&patches);
        let refreshes = context.signal_channel(SIGNAL_REFRESH, ignored);
        let refresh = selector.add_receive(&refreshes);
        let forced = context.signal_channel(SIGNAL_FORCE_CONTINUE_AS_NEW, ignored);
        let force = selector.add_receive(&forced);
        let migrations = context.signal_channel(SIGNAL_MIGRATE, ignored);
        let migrate = selector.add_receive(&migrations);

        let timer = self
            .wakeup_timer(next_wakeup)
            .map(|timer| selector.add_future(&timer));
        let watcher = (self.watching.as_ref()).map(|(_, future)| selector.add_future(future));

        log!(
            self,
            debug,
            ?next_wakeup,
            watching = watcher.is_some(),
            "sleeping"
        );
        loop {
            let case = self.wait(selector.select(&context)).await;
            if case == Some(update) {
                if let Some(Some(update)) = self.wait(updates.receive()).await {
                    self.pending_update = Some(update);
                }
            } else if case == Some(patch) {
                if let Some(Some(patch)) = self.wait(patches.receive()).await {
                    self.pending_patch = Some(patch);
                }
            } else if case == Some(refresh) {
                self.wait(refreshes.receive()).await;
                self.core.state.need_refresh = true;
            } else if case == Some(force) {
                self.wait(forced.receive()).await;
                self.force_continue_as_new = true;
            } else if case == Some(migrate) {
                self.wait(migrations.receive()).await;
                self.core.state.pending_migration = true;
            } else if case == timer {
                self.timer = None;
            } else if let Some((workflow_id, future)) = self.watching.take() {
                self.process_watcher_result(&workflow_id, future, true)
                    .await;
            }
            if !selector.has_pending(&context) {
                return;
            }
        }
    }

    fn wakeup_timer(&mut self, next_wakeup: Option<DateTime<Utc>>) -> Option<Future> {
        let now = self.now();
        let sleep_while_paused = self.core.tweakables.sleep_while_paused;
        let wakeup = if self.core.has_more_allow_all_backfills() {
            Some(add(now, Duration::SECOND))
        } else if sleep_while_paused && !self.core.can_take_action(false, false) {
            // Only an update can change that.
            None
        } else {
            next_wakeup
        };
        let wakeup = self.core.retention_expiration(wakeup).or(wakeup)?;
        let mut duration = sub(wakeup, now);
        if !self.core.tweakables.allow_zero_sleep && duration <= Duration::ZERO {
            // Old versions always started a timer.
            duration = Duration::SECOND;
        }
        if !self.core.tweakables.reuse_timer {
            return Some(self.context.new_timer(duration, ""));
        }
        if self.timer.as_ref().is_none_or(|(_, end)| *end != wakeup) {
            self.timer = Some((self.context.new_timer(duration, ""), wakeup));
        }
        self.timer.as_ref().map(|(timer, _)| timer.clone())
    }

    // Actions

    fn add_start(
        &mut self,
        nominal: DateTime<Utc>,
        actual: DateTime<Utc>,
        overlap_policy: i32,
        manual: bool,
    ) {
        let start = BufferedStart {
            nominal_time: Some(to_proto_timestamp(nominal)),
            actual_time: Some(to_proto_timestamp(actual)),
            overlap_policy,
            manual,
            ..Default::default()
        };
        let limit = usize::try_from(self.core.tweakables.max_buffer_size).unwrap_or(0);
        let dropped = self.core.info.buffer_dropped;
        add_start(&mut self.core.state, &mut self.core.info, start, limit);
        if self.core.info.buffer_dropped != dropped {
            log!(self, warn, start_time = %nominal, manual, "Buffer too large");
            defs::SCHEDULE_BUFFER_OVERRUNS
                .with(&self.metrics())
                .record(1);
        }
    }

    /// Starts what can start now. Returns whether there may be more to do at once.
    async fn process_buffer(&mut self) -> bool {
        if self.core.state.need_refresh {
            self.refresh_workflows().await;
        }
        let Some(workflow) = self.core.start_workflow().cloned() else {
            self.core.state.buffered_starts.clear();
            return false;
        };
        if self.core.state.buffered_starts.is_empty() {
            return false;
        }
        let running = !self.core.info.running_workflows.is_empty();
        let action = process_buffer(
            mem::take(&mut self.core.state.buffered_starts),
            running,
            self.core.policies.overlap_policy(),
        );
        self.core.info.overlap_skipped += action.overlap_skipped();
        for (policy, count) in &action.overlap_skipped_by_policy {
            let tag = Tag::new("schedule_overlap_policy", format!("{policy:?}"));
            defs::SCHEDULE_OVERLAP_SKIPPED
                .with(&self.metrics())
                .record_with(*count, &[tag]);
        }
        self.core.state.buffered_starts = action.new_buffer;

        let mut try_again = false;
        let overlapping = action.overlapping_starts.into_iter();
        let starts = overlapping
            .map(|start| (start, false))
            .chain(action.non_overlapping_start.map(|start| (start, true)));
        for (start, non_overlapping) in starts {
            if !self.core.can_take_action(start.manual, true) {
                // Go on until the buffer is empty.
                try_again = true;
                continue;
            }
            let tag = Tag::new("schedule_action", "start_workflow");
            match self.start_workflow(&start, &workflow).await {
                Ok(result) => {
                    defs::SCHEDULE_ACTION_SUCCESS
                        .with(&self.metrics())
                        .record_with(1, &[tag]);
                    let tweakables = &self.core.tweakables;
                    record_action(
                        &mut self.core.info,
                        result,
                        non_overlapping,
                        tweakables.version,
                        usize::try_from(tweakables.recent_action_count).unwrap_or(0),
                    );
                }
                Err(error) => {
                    log!(self, error, %error, "Failed to start workflow");
                    let error_type = error.application_info().map(|info| info.r#type.as_str());
                    // That one is not the fault of the server.
                    if error_type != Some(ALREADY_STARTED) {
                        defs::SCHEDULE_ACTION_ERRORS
                            .with(&self.metrics())
                            .record_with(1, &[tag]);
                    }
                    try_again = true;
                }
            }
        }

        if action.need_terminate || action.need_cancel {
            for execution in self.core.info.running_workflows.clone() {
                if action.need_terminate {
                    self.terminate_workflow(execution).await;
                } else {
                    self.cancel_workflow(execution).await;
                }
            }
        }

        // What is left waits for a workflow, so something has to wake the schedule when that closes.
        // One watcher is enough: after it returns, this is called again.
        if !self.core.state.buffered_starts.is_empty() && self.watching.is_none() {
            match self.core.info.running_workflows.first().cloned() {
                Some(execution) => self.start_watcher(execution),
                None => log!(self, error, "have buffered workflows but none running"),
            }
        }
        try_again
    }

    fn identity(&self) -> String {
        let state = &self.core.state;
        format!(
            "temporal-scheduler-{}-{}",
            state.namespace, state.schedule_id
        )
    }

    fn new_uuid(&mut self) -> String {
        if self.core.uuids.is_empty() {
            let batch = self.context.side_effect(|| {
                let uuids: Vec<_> = (0..UUID_BATCH)
                    .map(|_| uuid::Uuid::new_v4().to_string())
                    .collect();
                value::single(value::json(&uuids))
            });
            self.core.uuids = value::from_json(value::first(Some(&batch)))
                .unwrap_or_else(|error| panic!("cannot read recorded IDs: {error}"));
        }
        self.core
            .uuids
            .pop_front()
            .expect("a batch has more than one ID")
    }

    async fn local_activity<T: Message + Name>(
        &mut self,
        options: LocalActivityOptions,
        activity_type: &str,
        request: &T,
    ) -> Result<Option<Payloads>, Error> {
        let input = [value::message(request)];
        let future = self
            .context
            .execute_local_activity(options, activity_type, input);
        self.wait(future.get()).await
    }

    /// The options and the request that start a workflow.
    fn start_request(
        &mut self,
        start: &BufferedStart,
        workflow: &NewWorkflowExecutionInfo,
    ) -> (LocalActivityOptions, StartWorkflowExecutionRequest) {
        let mut options = default_local_options();
        options.schedule_to_close = if start.manual {
            Duration::MINUTE
        } else {
            // It is not worth starting it any later.
            let actual = from_proto_timestamp(start.actual_time.as_ref());
            let deadline = add(actual, self.core.catchup_window());
            sub(deadline, self.now()).clamp(START_TO_CLOSE, Duration::HOUR)
        };

        let seconds = from_proto_timestamp(start.nominal_time.as_ref()).timestamp();
        let nominal = DateTime::from_timestamp(seconds, 0).unwrap_or_default();
        let allow_all = start.overlap_policy == Policy::AllowAll as i32;
        // Starts from the CHASM scheduler have IDs already.
        let fixed = self.core.has(version::MIGRATION_HANDOFF_FIXES);
        let workflow_id = if fixed && !start.workflow_id.is_empty() {
            start.workflow_id.clone()
        } else if allow_all || self.core.tweakables.always_append_timestamp {
            format!("{}-{}", workflow.workflow_id, rfc3339(nominal))
        } else {
            workflow.workflow_id.clone()
        };
        let request_id = if fixed && !start.request_id.is_empty() {
            start.request_id.clone()
        } else {
            self.new_uuid()
        };

        let state = &self.core.state;
        let mut last_completion_result = state.last_completion_result.clone();
        let mut continued_failure = state.continued_failure.clone();
        if allow_all && self.core.has(version::DONT_TRACK_OVERLAPPING) {
            last_completion_result = None;
            continued_failure = None;
        }
        // Protects against starting it twice after a workflow task that failed.
        let reuse_policy = if start.manual {
            WorkflowIdReusePolicy::AllowDuplicate
        } else {
            WorkflowIdReusePolicy::RejectDuplicate
        };
        let mut search_attributes = workflow.search_attributes.clone().unwrap_or_default();
        search_attributes.indexed_fields.extend([
            (
                sadefs::TEMPORAL_SCHEDULED_START_TIME.to_owned(),
                value::json(&GoTime(nominal)),
            ),
            (
                sadefs::TEMPORAL_SCHEDULED_BY_ID.to_owned(),
                value::json(&state.schedule_id),
            ),
        ]);
        let request = StartWorkflowExecutionRequest {
            workflow_id,
            workflow_type: workflow.workflow_type.clone(),
            task_queue: workflow.task_queue.clone(),
            input: workflow.input.clone(),
            workflow_execution_timeout: workflow.workflow_execution_timeout,
            workflow_run_timeout: workflow.workflow_run_timeout,
            workflow_task_timeout: workflow.workflow_task_timeout,
            identity: self.identity(),
            request_id,
            workflow_id_reuse_policy: reuse_policy.into(),
            retry_policy: workflow.retry_policy.clone(),
            memo: workflow.memo.clone(),
            search_attributes: Some(search_attributes),
            header: workflow.header.clone(),
            last_completion_result,
            continued_failure,
            user_metadata: workflow.user_metadata.clone(),
            priority: workflow.priority.clone(),
            versioning_override: workflow.versioning_override.clone(),
            ..Default::default()
        };
        (options, request)
    }

    async fn start_workflow(
        &mut self,
        start: &BufferedStart,
        workflow: &NewWorkflowExecutionInfo,
    ) -> Result<ScheduleActionResult, Error> {
        let (options, request) = self.start_request(start, workflow);
        let workflow_id = request.workflow_id.clone();
        let mut request = StartWorkflowRequest {
            request: Some(request),
            completed_rate_limit_sleep: false,
        };
        let result = loop {
            let result = self
                .local_activity(options.clone(), START_WORKFLOW, &request)
                .await;
            let delay = result.as_ref().err().and_then(rate_limit_delay);
            let Some(delay) = delay else { break result? };
            defs::SCHEDULE_RATE_LIMITED.with(&self.metrics()).record(1);
            let context = self.context.clone();
            // This workflow is never cancelled from inside.
            let _ = self.wait(context.sleep(delay)).await;
            request.completed_rate_limit_sleep = true;
        };
        let started: StartWorkflowResponse = value::to_message(value::first(result.as_ref()))
            .map_err(|error| Error::application(error.to_string(), "", false))?;

        if !start.manual {
            let time = |time: Option<Timestamp>| from_proto_timestamp(time.as_ref());
            let real = time(started.real_start_time);
            let desired = time(start.desired_time.or(start.actual_time));
            let metrics = self.metrics();
            defs::SCHEDULE_ACTION_DELAY
                .with(&metrics)
                .record(sub(real, desired));
            defs::SCHEDULE_ACTION_E2_E_DELAY
                .with(&metrics)
                .record(sub(real, time(start.actual_time)));
        }
        let status = if self.core.has(version::ACTION_RESULT_INCLUDES_STATUS) {
            Status::Running
        } else {
            Status::Unspecified
        };
        Ok(ScheduleActionResult {
            schedule_time: start.actual_time,
            actual_time: started.real_start_time,
            start_workflow_result: Some(WorkflowExecution {
                workflow_id,
                run_id: started.run_id,
            }),
            start_workflow_status: status.into(),
        })
    }

    async fn cancel_workflow(&mut self, execution: WorkflowExecution) {
        let request = CancelWorkflowRequest {
            request_id: self.new_uuid(),
            identity: self.identity(),
            execution: Some(execution),
            reason: "cancelled by schedule overlap policy".to_owned(),
        };
        // If this fails, the next action tries it again.
        if let Err(error) = self
            .local_activity(default_local_options(), CANCEL_WORKFLOW, &request)
            .await
        {
            log!(self, error, %error, "cancel workflow failed");
            defs::SCHEDULE_CANCEL_WORKFLOW_ERRORS
                .with(&self.metrics())
                .record(1);
        }
    }

    async fn terminate_workflow(&mut self, execution: WorkflowExecution) {
        let request = TerminateWorkflowRequest {
            request_id: self.new_uuid(),
            identity: self.identity(),
            execution: Some(execution),
            reason: "terminated by schedule overlap policy".to_owned(),
        };
        if let Err(error) = self
            .local_activity(default_local_options(), TERMINATE_WORKFLOW, &request)
            .await
        {
            log!(self, error, %error, "terminate workflow failed");
            defs::SCHEDULE_TERMINATE_WORKFLOW_ERRORS
                .with(&self.metrics())
                .record(1);
        }
    }

    // Workflows that the schedule started

    /// Finds out which of the running workflows still run.
    async fn refresh_workflows(&mut self) {
        let watch = |execution: &WorkflowExecution| {
            let future = self.context.execute_local_activity(
                default_local_options(),
                WATCH_WORKFLOW,
                [value::message(&watch_request(execution, false))],
            );
            (execution.workflow_id.clone(), future)
        };
        // All at once, and then one result after the other.
        let watched: Vec<_> = self.core.info.running_workflows.iter().map(watch).collect();
        for (workflow_id, future) in watched {
            self.process_watcher_result(&workflow_id, future, false)
                .await;
        }
        self.core.state.need_refresh = false;
    }

    fn start_watcher(&mut self, execution: WorkflowExecution) {
        let options = ActivityOptions {
            start_to_close: Duration::from_hours(365 * 24),
            heartbeat: Duration::from_secs(65),
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(to_proto_duration(Duration::SECOND)),
                backoff_coefficient: 2.0,
                maximum_interval: Some(to_proto_duration(Duration::from_secs(30))),
                ..Default::default()
            }),
            ..Default::default()
        };
        let input = [value::message(&watch_request(&execution, true))];
        let future = (self.context).execute_activity(options, WATCH_WORKFLOW, input);
        self.watching = Some((execution.workflow_id, future));
    }

    async fn process_watcher_result(&mut self, workflow_id: &str, future: Future, long_poll: bool) {
        let result = self.wait(future.get()).await.and_then(|result| {
            value::to_message::<WatchWorkflowResponse>(value::first(result.as_ref()))
                .map_err(|error| Error::application(error.to_string(), "", false))
        });
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                let workflow = workflow_id;
                log!(self, error, workflow, %error, long_poll, "error from workflow watcher future");
                return;
            }
        };
        let status = response.status();
        if status == Status::Running {
            if long_poll {
                log!(
                    self,
                    warn,
                    workflow_id,
                    "watcher returned for running workflow"
                );
            }
            return;
        }

        let info = &mut self.core.info;
        let running = &mut info.running_workflows;
        match running.iter().position(|w| w.workflow_id == workflow_id) {
            Some(i) => {
                running.remove(i);
            }
            // A refresh was faster than the watcher.
            None => log!(
                self,
                warn,
                workflow_id,
                long_poll,
                "just-closed workflow not found in running list"
            ),
        }
        if self.core.has(version::ACTION_RESULT_INCLUDES_STATUS) {
            let action = self.core.info.recent_actions.iter_mut().find(|action| {
                let execution = action.start_workflow_result.as_ref();
                execution.map_or("", |e| &e.workflow_id) == workflow_id
            });
            if let Some(action) = action {
                action.start_workflow_status = response.status;
            }
        }
        self.pause_on_failure(workflow_id, status, &response);

        let size = match response.result_failure {
            Some(ResultFailure::Result(result)) => {
                let size = result.encoded_len();
                self.core.state.last_completion_result = Some(result);
                self.core.state.continued_failure = None;
                Some(size)
            }
            // The result of the workflow before stays.
            Some(ResultFailure::Failure(failure)) => {
                let size = failure.encoded_len();
                self.core.state.continued_failure = Some(failure);
                Some(size)
            }
            None => None,
        };
        if let Some(size) = size {
            defs::SCHEDULE_PAYLOAD_SIZE
                .with(&self.metrics())
                .record(size as i64);
        }
        self.update_desired_time(long_poll, response.close_time);
        log!(
            self,
            debug,
            workflow_id,
            ?status,
            long_poll,
            "started workflow finished"
        );
    }

    fn pause_on_failure(&mut self, id: &str, status: Status, response: &WatchWorkflowResponse) {
        let failed = match status {
            Status::Failed | Status::TimedOut => true,
            Status::Canceled | Status::Terminated => {
                self.core.tweakables.canceled_terminated_count_as_failures
            }
            _ => false,
        };
        if !failed || !self.core.policies.pause_on_failure || self.core.schedule_state.paused {
            return;
        }
        let notes = match status {
            Status::Failed => {
                let message = match &response.result_failure {
                    Some(ResultFailure::Failure(failure)) => &failure.message,
                    _ => "",
                };
                format!("paused due to workflow failure: {id}: {message}")
            }
            Status::TimedOut => format!("paused due to workflow timeout: {id}"),
            _ => self.core.schedule_state.notes.clone(),
        };
        self.core.pause(true, notes);
    }

    /// The delay of a start that had to wait counts from the end of the workflow before. This goes
    /// into the arguments of the next run, so older versions have to go on as they did.
    fn update_desired_time(&mut self, long_poll: bool, closed: Option<Timestamp>) {
        let fixed = self.core.has(version::REFRESH_COMPLETION_DESIRED_TIME);
        let policy = self.core.policies.overlap_policy;
        let Some(next) = self.core.state.buffered_starts.first_mut() else {
            return;
        };
        // A start that may overlap waits for nothing.
        let waits = resolve_policy(next.overlap_policy, policy) != Policy::AllowAll as i32;
        if long_poll || (fixed && waits && has_waited(next, closed)) {
            next.desired_time = closed;
        }
    }

    // What others see of the schedule

    fn record_action_payload_size(&self) {
        if let Some(start) = self.core.start_workflow() {
            let input = start.input.as_ref().map_or(0, Message::encoded_len);
            let memo = start.memo.as_ref().map_or(0, Message::encoded_len);
            defs::SCHEDULE_PAYLOAD_SIZE
                .with(&self.metrics())
                .record((input + memo) as i64);
        }
    }

    /// Changes the search attributes of the workflow to the given ones.
    fn update_custom_search_attributes(&mut self, new: BTreeMap<String, Payload>) {
        let mut changes = BTreeMap::new();
        for (name, payload) in &new {
            match encode_again(payload) {
                Ok(payload) => changes.insert(name.clone(), payload),
                Err(error) => {
                    log!(self, error, %error, "error updating search attributes of the schedule");
                    return;
                }
            };
        }
        let current = self.context.info().search_attributes.unwrap_or_default();
        for (name, current) in current.indexed_fields {
            if sadefs::is_reserved(&name) {
                continue;
            }
            match new.get(&name) {
                None => {
                    changes.insert(name, payload::nil());
                }
                Some(new) if new.data == current.data => {
                    changes.remove(&name);
                }
                Some(_) => {}
            }
        }
        if !changes.is_empty() {
            self.context.upsert_search_attributes(SearchAttributes {
                indexed_fields: changes,
            });
        }
    }

    fn update_memo_and_search_attributes(&mut self) {
        let base = time_value(self.core.state.last_processed_time.as_ref());
        let upcoming = self
            .core
            .upcoming(self.core.tweakables.future_action_count_for_list);
        let times = if self.core.has(version::NEW_CACHE_AND_JITTER) {
            upcoming.collect(|after| self.next_time(Some(base), after).map(|(_, next)| next))
        } else {
            upcoming.collect(|after| self.core.peek(after).ok().flatten())
        };
        let new = self.core.list_info(times);
        let info = self.context.info();

        let memo = info.memo.unwrap_or_default();
        let current = memo
            .fields
            .get(MEMO_INFO)
            .and_then(|payload| ScheduleListInfo::decode(&payload.data[..]).ok());
        if current.as_ref() != Some(&new) {
            // As bytes, because Go would write the message as JSON.
            let payload = payload::from_bytes(new.encode_to_vec());
            self.context.upsert_memo(Memo {
                fields: [(MEMO_INFO.to_owned(), payload)].into(),
            });
        }

        let paused = self.core.schedule_state.paused;
        let attributes = info.search_attributes.unwrap_or_default();
        let current = attributes
            .indexed_fields
            .get(sadefs::TEMPORAL_SCHEDULE_PAUSED)
            .and_then(|payload| value::from_json::<bool>(Some(payload)).ok());
        if current != Some(paused) {
            let name = sadefs::TEMPORAL_SCHEDULE_PAUSED.to_owned();
            self.context.upsert_search_attributes(SearchAttributes {
                indexed_fields: [(name, value::json(&paused))].into(),
            });
        }
    }

    // Options

    /// Records the options when they change, so that a replay has the same ones.
    fn update_tweakables(&mut self) {
        let recorded = self.context.mutable_side_effect(
            "tweakables",
            || self.current_tweakables(),
            |tweakables| value::single(value::json(tweakables)),
            |recorded, tweakables| tweakables.is_recorded(recorded),
        );
        if let Err(error) = self.core.tweakables.update(&recorded) {
            panic!("can't decode TweakablePolicies:{error}");
        }
    }

    fn current_tweakables(&self) -> Tweakables {
        let mut new = Tweakables::current();
        let before = &self.core.tweakables;
        let ceiling = self.settings.version_ceiling();
        let version_override = self.settings.version_override();
        let supported = (new.version..=version::LATEST).contains(&version_override);
        let recorded = if supported {
            version_override
        } else {
            new.version
        };
        if ceiling > recorded && !(before.version_ceiling_set && before.version_ceiling == ceiling)
        {
            tracing::warn!(
                ceiling,
                recorded_version = new.version,
                "worker.schedulerV1VersionCeiling above the version this binary records; no effect"
            );
        }
        if version_override >= 0 && !supported {
            tracing::warn!(
                version_override,
                default_version = new.version,
                latest_supported_version = version::LATEST,
                "worker.schedulerV1VersionOverride is outside the supported range; ignored"
            );
        }
        (new.version, new.version_ceiling) =
            determine_version_transition(new.version, before.version, ceiling, version_override);
        new.version_ceiling_set = true;
        // Older workers do not know these.
        if new.version >= version::TRIGGER_IMMEDIATELY_TIMESTAMP {
            let schedule_id = &self.core.state.schedule_id;
            new.enable_chasm_migration = self.settings.migration_selected(schedule_id);
            new.migrate_with_running_workflows = self.settings.migrate_with_running_workflows();
        }
        new
    }
}

/// How long the activity asks to wait before it is tried again.
fn rate_limit_delay(error: &Error) -> Option<Duration> {
    let info = error.application_info()?;
    let details = value::first(info.details.as_ref()).filter(|_| info.r#type == RATE_LIMITED)?;
    let details: RateLimitedDetails = value::from_json(Some(details)).ok()?;
    Some(Duration(details.delay))
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::schedule::v1::IntervalSpec;

    use super::*;

    fn at(seconds: i64) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos: 0 })
    }

    fn args() -> StartScheduleArgs {
        StartScheduleArgs {
            schedule: Some(Schedule {
                spec: Some(ScheduleSpec {
                    interval: vec![IntervalSpec {
                        interval: Some(to_proto_duration(Duration::HOUR)),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn core() -> Core {
        let mut core = Core::new(args(), Tweakables::current());
        core.set_defaults();
        core.compile(&SpecBuilder::new(|| 0, || 0)).unwrap();
        core
    }

    #[test]
    fn list_info_has_the_next_times() {
        let now = DateTime::from_timestamp(10, 0).unwrap();
        let info = list_info(args(), now, &SpecBuilder::new(|| 0, || 0), -1, -1);
        let times: Vec<_> = info.future_action_times.iter().map(|t| t.seconds).collect();
        assert_eq!(times, [3600, 7200, 10800, 14400, 18000]);
    }

    #[test]
    fn future_times_regard_updates_and_limits() {
        let mut core = core();
        core.state.last_processed_time = at(0);
        core.info.update_time = at(4000);
        core.schedule_state.limited_actions = true;
        core.schedule_state.remaining_actions = 2;
        let times = |core: &Core| {
            let info = core.describe().info.unwrap();
            let times = info.future_action_times.iter().map(|t| t.seconds);
            times.collect::<Vec<_>>()
        };
        assert_eq!(times(&core), [7200, 10800]);
        core.tweakables.version = 8;
        assert_eq!(times(&core).len(), 10);
        assert_eq!(times(&core)[0], 3600);
    }

    #[test]
    #[allow(deprecated)]
    fn matching_times_are_checked() {
        let mut core = core();
        let mut request = ListScheduleMatchingTimesRequest {
            start_time: at(0),
            ..Default::default()
        };
        assert!(core.list_matching_times(&request).is_err());
        request.end_time = at(7200);
        let times = core.list_matching_times(&request).unwrap();
        assert_eq!(times.start_time, [at(3600).unwrap(), at(7200).unwrap()]);
        core.compiled = None;
        core.info.invalid_schedule_error = "bad".to_owned();
        assert_eq!(
            core.list_matching_times(&request),
            Err("invalid schedule: bad".to_owned())
        );
    }

    #[test]
    fn retention_starts_when_nothing_is_left() {
        let mut core = core();
        core.info.create_time = at(100);
        let next = DateTime::from_timestamp(3600, 0);
        assert_eq!(core.retention_expiration(next), None);
        let expiration = DateTime::from_timestamp(100 + 7 * 24 * 3600, 0);
        assert_eq!(core.retention_expiration(None), expiration);
        core.schedule_state.limited_actions = true;
        assert_eq!(core.retention_expiration(next), expiration);
        core.schedule_state.paused = true;
        assert_eq!(core.retention_expiration(None), None);
    }

    #[test]
    fn desired_time_moves_only_for_starts_that_waited() {
        let start = BufferedStart {
            actual_time: at(10),
            ..Default::default()
        };
        assert!(!has_waited(&start, None));
        assert!(!has_waited(&start, at(9)));
        assert!(has_waited(&start, at(20)));
        let later = BufferedStart {
            desired_time: at(30),
            ..start
        };
        assert!(!has_waited(&later, at(20)));
    }

    #[test]
    fn search_attributes_lose_their_type() {
        let mut number = value::json(&5);
        number.metadata.insert("type".to_owned(), b"Int"[..].into());
        let again = encode_again(&number).unwrap();
        assert_eq!(&again.data[..], b"5");
        assert_eq!(again.metadata.len(), 1);
        let null = encode_again(&value::json(&serde_json::Value::Null)).unwrap();
        assert_eq!(null, payload::nil());
        assert!(encode_again(&value::message(&Memo::default())).is_err());
    }

    #[test]
    fn signals_without_a_value_are_ignored() {
        assert_eq!(optional::<SchedulePatch>(None), Ok(None));
        let nil = value::single(payload::nil());
        assert_eq!(optional::<SchedulePatch>(Some(&nil)), Ok(None));
        let patch = SchedulePatch {
            pause: "x".to_owned(),
            ..Default::default()
        };
        let input = value::single(value::message(&patch));
        assert_eq!(optional(Some(&input)), Ok(Some(patch)));
    }

    #[test]
    fn rate_limit_details() {
        let details = value::json(&RateLimitedDetails { delay: 7 });
        let limited = Error::application(RATE_LIMITED, RATE_LIMITED, true);
        assert_eq!(rate_limit_delay(&limited), None);
        let limited = limited.with_details(value::single(details));
        assert_eq!(rate_limit_delay(&limited), Some(Duration(7)));
    }
}
