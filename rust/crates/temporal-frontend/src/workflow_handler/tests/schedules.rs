//! The cases on schedules of `workflow_handler_test.go`, and what is sent on.

use prost::Message;
use prost_types::{Duration, Timestamp};
use temporal_common::{payload, timestamp::to_proto_timestamp};
use temporal_persistence_visibility::query::{ChasmMapper, scheduler_archetype_id};
use temporal_proto::temporal::{
    api::{
        common::v1::{FastForwardConfig, Memo, SearchAttributes, WorkflowExecution},
        deployment::v1::WorkerDeploymentVersion,
        enums::v1::ScheduleOverlapPolicy,
        errordetails::v1::WorkflowExecutionAlreadyStartedFailure,
        schedule::v1::{
            BackfillRequest, IntervalSpec, Range, Schedule, ScheduleAction, ScheduleInfo,
            ScheduleListInfo, SchedulePatch, SchedulePolicies, ScheduleSpec, ScheduleState,
            StructuredCalendarSpec, TriggerImmediatelyRequest, schedule_action::Action,
        },
        workflow::v1::{
            NewWorkflowExecutionInfo, VersioningOverride, WorkflowExecutionInfo,
            versioning_override::{Override, PinnedOverride, PinnedOverrideBehavior},
        },
    },
    server::api::{
        chasm::v1::VisibilityExecutionInfo,
        schedule::v1::{DescribeResponse, FullUpdateRequest, StartScheduleArgs},
    },
};
use temporal_searchattribute::TypeMap;
use temporal_workflow::value;

use super::{visibility::Visibility, *};

const SCHEDULE: &str = "test-schedule";
const WORKFLOW_ID: &str = "temporal-sys-scheduler:test-schedule";
const NAMESPACE_ID: &str = "test-namespace-id";

struct NoFields(TypeMap);

impl ChasmMapper for NoFields {
    fn field(&self, _: &str) -> Option<String> {
        None
    }

    fn alias(&self, _: &str) -> Option<String> {
        None
    }

    fn type_map(&self) -> &TypeMap {
        &self.0
    }

    fn overridden_system_fields(&self) -> &TypeMap {
        &self.0
    }
}

struct Fixture {
    handler: Arc<dyn WorkflowService>,
    history: Arc<History>,
    scheduler: Arc<Scheduler>,
    visibility: Arc<Visibility>,
}

impl Fixture {
    fn with(settings: &[(&str, Value)], visibility: Visibility) -> Self {
        let history = Arc::new(History::default());
        let scheduler = Arc::new(Scheduler::default());
        let visibility = Arc::new(visibility);
        let services = Services {
            history: history.clone(),
            matching: Arc::new(Matching::default()),
            matching_routes: None,
            worker_states: Arc::new(WorkerStates::default()),
            stores: visibility::stores_with(visibility.clone()),
        };
        let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
        let handler = plain_handler(&testing::config(settings), registry, services)
            .with_scheduler(scheduler.clone(), Arc::new(NoFields(TypeMap::new())));
        Self {
            handler: Arc::new(handler),
            history,
            scheduler,
            visibility,
        }
    }

    fn new(settings: &[(&str, Value)]) -> Self {
        Self::with(settings, Visibility::default())
    }

    async fn create(
        &self,
        schedule: Schedule,
        initial_patch: Option<SchedulePatch>,
    ) -> Result<Response<CreateScheduleResponse>, Status> {
        let request = CreateScheduleRequest {
            schedule: Some(schedule),
            initial_patch,
            ..create()
        };
        self.handler.create_schedule(Request::new(request)).await
    }

    async fn update(&self, schedule: Schedule) -> Result<Response<UpdateScheduleResponse>, Status> {
        let request = UpdateScheduleRequest {
            schedule: Some(schedule),
            ..update()
        };
        self.handler.update_schedule(Request::new(request)).await
    }

    async fn patch(&self, patch: SchedulePatch) -> Result<Response<PatchScheduleResponse>, Status> {
        let request = PatchScheduleRequest {
            namespace: NAMESPACE.into(),
            schedule_id: SCHEDULE.into(),
            patch: Some(patch),
            ..Default::default()
        };
        self.handler.patch_schedule(Request::new(request)).await
    }

    /// The message in the last signal to a workflow, which must have this name.
    #[track_caller]
    fn signaled<T: Message + prost::Name + Default>(&self, name: &str) -> T {
        let request = lock(&self.history.requests).signal.pop().unwrap();
        assert_eq!(request.namespace_id, NAMESPACE_ID);
        let signal = request.signal_request.unwrap();
        assert_eq!(signal.signal_name, name);
        assert_eq!(signal.workflow_execution, workflow());
        value::to_message(value::first(signal.input.as_ref())).unwrap()
    }

    #[track_caller]
    fn assert_nothing_sent(&self) {
        assert!(lock(&self.history.requests).metadata.is_empty());
        assert!(lock(&self.scheduler.requests).metadata.is_empty());
    }
}

/// All schedules are workflows.
fn v1() -> Vec<(&'static str, Value)> {
    vec![
        (
            keys::ENABLE_CHASM_SCHEDULER_CREATION.key(),
            Value::from(false),
        ),
        (
            keys::ENABLE_CHASM_SCHEDULER_ROUTING.key(),
            Value::from(false),
        ),
    ]
}

fn with(
    settings: Vec<(&'static str, Value)>,
    key: &'static str,
    value: Value,
) -> Vec<(&'static str, Value)> {
    [settings, vec![(key, value)]].concat()
}

fn disabled(validation: &str) -> Vec<(&'static str, Value)> {
    let validations = Value::from(vec![Value::from(validation)]);
    with(
        v1(),
        keys::FRONTEND_DISABLED_SCHEDULE_VALIDATIONS.key(),
        validations,
    )
}

fn workflow() -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: WORKFLOW_ID.into(),
        run_id: String::new(),
    })
}

fn started_workflow() -> NewWorkflowExecutionInfo {
    NewWorkflowExecutionInfo {
        workflow_id: "workflow-id".into(),
        workflow_type: Some(WorkflowType {
            name: "workflow-type".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "task-queue".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn starting(start: NewWorkflowExecutionInfo) -> Schedule {
    Schedule {
        action: Some(ScheduleAction {
            action: Some(Action::StartWorkflow(start)),
        }),
        ..Default::default()
    }
}

fn schedule() -> Schedule {
    starting(started_workflow())
}

fn with_spec(spec: ScheduleSpec) -> Schedule {
    Schedule {
        spec: Some(spec),
        ..schedule()
    }
}

fn create() -> CreateScheduleRequest {
    CreateScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
        schedule: Some(schedule()),
        request_id: "request-id".into(),
        identity: "identity".into(),
        ..Default::default()
    }
}

fn update() -> UpdateScheduleRequest {
    UpdateScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
        schedule: Some(schedule()),
        request_id: "request-id".into(),
        ..Default::default()
    }
}

fn describe() -> Request<DescribeScheduleRequest> {
    Request::new(DescribeScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
    })
}

fn malformed_time(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp {
        seconds,
        nanos: 1_000_000_000,
    })
}

fn malformed_times() -> Schedule {
    with_spec(ScheduleSpec {
        start_time: malformed_time(0),
        end_time: malformed_time(3600),
        ..Default::default()
    })
}

fn negative_actions() -> Schedule {
    Schedule {
        state: Some(ScheduleState {
            remaining_actions: -1,
            ..Default::default()
        }),
        ..schedule()
    }
}

fn unknown_policy() -> Schedule {
    Schedule {
        policies: Some(SchedulePolicies {
            overlap_policy: 99,
            ..Default::default()
        }),
        ..schedule()
    }
}

fn backfill(request: BackfillRequest) -> SchedulePatch {
    SchedulePatch {
        backfill_request: vec![request],
        ..Default::default()
    }
}

fn trigger(request: TriggerImmediatelyRequest) -> SchedulePatch {
    SchedulePatch {
        trigger_immediately: Some(request),
        ..Default::default()
    }
}

fn hours(hours: i64) -> Option<Duration> {
    Some(Duration {
        seconds: hours * 3600,
        nanos: 0,
    })
}

fn every(interval: Duration, phase: Option<Duration>) -> Schedule {
    with_spec(ScheduleSpec {
        interval: vec![IntervalSpec {
            interval: Some(interval),
            phase,
        }],
        ..Default::default()
    })
}

fn excluding(calendar: StructuredCalendarSpec) -> Schedule {
    let mut schedule = every(hours(1).unwrap(), None);
    let spec = schedule.spec.as_mut().unwrap();
    spec.exclude_structured_calendar = vec![calendar];
    schedule
}

fn range(start: i32, end: i32, step: i32) -> Vec<Range> {
    vec![Range { start, end, step }]
}

fn text(name: &str, value: &str) -> (String, Payload) {
    (name.to_owned(), payload::from_string(value))
}

fn attributes(fields: &[(&str, &str)]) -> Option<SearchAttributes> {
    let fields = fields.iter().map(|(name, value)| text(name, value));
    Some(SearchAttributes {
        indexed_fields: fields.collect(),
    })
}

fn already_started() -> Status {
    let detail = WorkflowExecutionAlreadyStartedFailure::default();
    ServiceError::workflow_execution_already_started("already started", detail).into()
}

fn closed() -> Status {
    ServiceError::failed_precondition("schedule closed").into()
}

/// The running workflow of a schedule.
fn description() -> WorkflowExecutionInfo {
    WorkflowExecutionInfo {
        status: WorkflowExecutionStatus::Running.into(),
        r#type: Some(WorkflowType {
            name: "temporal-sys-scheduler-workflow".into(),
        }),
        ..Default::default()
    }
}

fn sentinel() -> WorkflowExecutionInfo {
    WorkflowExecutionInfo {
        r#type: Some(WorkflowType {
            name: "temporal-sys-dummy-workflow".into(),
        }),
        ..description()
    }
}

fn described(
    info: WorkflowExecutionInfo,
) -> Result<history::DescribeWorkflowExecutionResponse, Status> {
    Ok(history::DescribeWorkflowExecutionResponse {
        workflow_execution_info: Some(info),
        ..Default::default()
    })
}

#[track_caller]
fn assert_contains<T: std::fmt::Debug>(result: Result<Response<T>, Status>, message: &str) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert!(error.message().contains(message), "{error:?}");
}

#[track_caller]
fn assert_denied<T: std::fmt::Debug>(result: Result<Response<T>, Status>, message: &str) {
    let error = ServiceError::from(result.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    assert_eq!(error.message(), message);
}

/// `TestScheduleValidation`
#[tokio::test]
async fn rejects_invalid_schedules() {
    const START: &str = "start time is not a valid timestamp";
    const POLICY: &str = "unsupported overlap policy";
    const ACTIONS: &str = "remaining actions cannot be negative";

    let fixture = Fixture::new(&[]);
    for (schedule, message) in [
        (malformed_times(), START),
        (negative_actions(), ACTIONS),
        (unknown_policy(), POLICY),
    ] {
        assert_contains(fixture.create(schedule.clone(), None).await, message);
        assert_contains(fixture.update(schedule).await, message);
    }
    for (patch, message) in [
        (
            backfill(BackfillRequest {
                overlap_policy: 99,
                ..Default::default()
            }),
            POLICY,
        ),
        (
            backfill(BackfillRequest {
                start_time: malformed_time(0),
                ..Default::default()
            }),
            "backfill request 0 start time is not a valid timestamp",
        ),
        (
            trigger(TriggerImmediatelyRequest {
                overlap_policy: 99,
                ..Default::default()
            }),
            POLICY,
        ),
        (
            trigger(TriggerImmediatelyRequest {
                scheduled_time: malformed_time(0),
                ..Default::default()
            }),
            "trigger immediately request scheduled time is not a valid timestamp",
        ),
    ] {
        let result = fixture.create(Schedule::default(), Some(patch.clone()));
        assert_contains(result.await, message);
        assert_contains(fixture.patch(patch).await, message);
    }
    let result = fixture.create(malformed_times(), None).await;
    assert_invalid(
        result,
        "Invalid schedule: start time is not a valid timestamp: proto: timestamp (nanos:1000000000) has out-of-range nanos",
    );
    fixture.assert_nothing_sent();
}

/// `TestCanonicalizeScheduleSpec_ExcludeCalendarValidation`
#[tokio::test]
async fn checks_excluded_calendars() {
    let fixture = Fixture::new(&v1());
    let calendars = [
        StructuredCalendarSpec {
            hour: range(9, 17, 0),
            year: range(2030, 2040, 2),
            month: range(1, 12, 0),
            ..Default::default()
        },
        StructuredCalendarSpec {
            year: range(2000, 2100, 0),
            ..Default::default()
        },
    ];
    for calendar in calendars {
        fixture.update(excluding(calendar)).await.unwrap();
    }
    lock(&fixture.history.requests).metadata.clear();
    let year = |year| StructuredCalendarSpec {
        year,
        ..Default::default()
    };
    let second = |second| StructuredCalendarSpec {
        second,
        ..Default::default()
    };
    for (calendar, message) in [
        (year(range(2000, i32::MAX, 0)), "Year End"),
        (year(range(i32::MIN, 0, 0)), "Year Start"),
        (year(range(2000, 2001, -1)), "Year has invalid Step"),
        (second(range(-1, 0, 0)), "Second Start"),
        (second(range(0, 10, -1)), "Second has invalid Step"),
        (
            StructuredCalendarSpec {
                minute: range(0, i32::MAX, 0),
                ..Default::default()
            },
            "Minute End",
        ),
    ] {
        let schedule = excluding(calendar);
        assert_contains(fixture.update(schedule.clone()).await, "exclude calendar 0");
        assert_contains(fixture.update(schedule).await, message);
    }
    fixture.assert_nothing_sent();
}

/// `TestCanonicalizeScheduleSpec_IntervalDurationValidation`
#[tokio::test]
async fn checks_intervals() {
    const MAX_SECONDS: i64 = 315_576_000_000;
    const INTERVAL: &str = "interval is not a valid duration";
    const PHASE: &str = "phase is not a valid duration";

    let duration = |seconds, nanos| Duration { seconds, nanos };
    let fixture = Fixture::new(&v1());
    for (interval, phase) in [
        (duration(1, 0), None),
        (duration(1, 999_999_999), None),
        (duration(3600, 0), Some(duration(1800, 0))),
        (duration(MAX_SECONDS, 0), None),
        (duration(3600, 0), Some(duration(0, 0))),
    ] {
        fixture.update(every(interval, phase)).await.unwrap();
        let sent: FullUpdateRequest = fixture.signaled("update");
        let spec = sent.schedule.unwrap().spec.unwrap();
        assert_eq!(spec.interval[0].interval, Some(interval));
    }
    lock(&fixture.history.requests).metadata.clear();
    for (interval, phase, message) in [
        (duration(2, -1), None, INTERVAL),
        (duration(0, 1_000_000_000), None, INTERVAL),
        (duration(MAX_SECONDS + 1, 0), None, INTERVAL),
        (duration(-MAX_SECONDS - 1, 0), None, INTERVAL),
        (duration(2, 0), Some(duration(0, 1_000_000_000)), PHASE),
        (duration(10, 0), Some(duration(1, -1)), PHASE),
        (duration(10, 0), Some(duration(0, -1_000_000_000)), PHASE),
        (duration(0, 500_000_000), None, "interval is too small"),
        (duration(10, 0), Some(duration(-1, 0)), "phase is negative"),
        (
            duration(10, 0),
            Some(duration(10, 0)),
            "phase cannot be greater than Interval",
        ),
    ] {
        assert_contains(fixture.update(every(interval, phase)).await, message);
    }
    fixture.assert_nothing_sent();
}

/// `TestScheduleValidationKillSwitches` and `TestCanonicalizeScheduleSpec_DurationValidationKillSwitch`
#[tokio::test]
async fn checks_can_be_turned_off() {
    let malformed = Duration {
        seconds: 2,
        nanos: -1,
    };
    // Cheap to compile, although it is out of range.
    let excluded = StructuredCalendarSpec {
        year: range(1999, 0, 0),
        ..Default::default()
    };
    for (validation, schedule, message) in [
        (
            "Scheduler-Duration",
            every(malformed, None),
            "interval is not a valid duration",
        ),
        (
            "scheduler-timestamp",
            malformed_times(),
            "start time is not a valid timestamp",
        ),
        (
            "scheduler-remaining-actions",
            negative_actions(),
            "remaining actions cannot be negative",
        ),
        (
            "scheduler-overlap-policy",
            unknown_policy(),
            "unsupported overlap policy",
        ),
        (
            "scheduler-exclude-calendar",
            excluding(excluded),
            "exclude calendar 0",
        ),
    ] {
        for settings in [v1(), disabled("versioning-override")] {
            let result = Fixture::new(&settings).update(schedule.clone()).await;
            assert_contains(result, message);
        }
        let fixture = Fixture::new(&disabled(validation));
        fixture.update(schedule).await.unwrap();
        let sent: FullUpdateRequest = fixture.signaled("update");
        let spec = sent.schedule.unwrap().spec.unwrap();
        match validation {
            "Scheduler-Duration" => {
                let interval = spec.interval[0].interval.unwrap();
                let nanos = interval.seconds * 1_000_000_000 + i64::from(interval.nanos);
                assert_eq!(nanos, 1_999_999_999);
            }
            "scheduler-timestamp" => {
                let seconds = |time: Option<Timestamp>| {
                    let time = time.unwrap();
                    time.seconds + i64::from(time.nanos) / 1_000_000_000
                };
                assert_eq!(seconds(spec.start_time), 1);
                assert_eq!(seconds(spec.end_time), 3601);
            }
            _ => {}
        }
    }
}

/// `TestValidateStartWorkflowArgsForSchedule_*`
#[tokio::test]
async fn checks_the_workflow() {
    type Change = fn(&mut NewWorkflowExecutionInfo);
    let override_with = |r#override| {
        starting(NewWorkflowExecutionInfo {
            versioning_override: Some(VersioningOverride {
                r#override: Some(r#override),
                ..Default::default()
            }),
            ..started_workflow()
        })
    };
    let fixture = Fixture::new(&v1());
    let not_upgraded = override_with(Override::AutoUpgrade(false));
    let result = fixture.update(not_upgraded.clone()).await;
    assert_contains(result, "auto-upgrade override must be true");
    let pinned = override_with(Override::Pinned(PinnedOverride {
        behavior: PinnedOverrideBehavior::Pinned.into(),
        version: Some(WorkerDeploymentVersion {
            build_id: "build-id".into(),
            ..Default::default()
        }),
    }));
    let result = fixture.update(pinned).await;
    assert_contains(result, "WorkerDeploymentName cannot be empty");
    let cases: [(Change, &str); 4] = [
        (
            |w| w.workflow_type = None,
            "WorkflowType is not set on request.",
        ),
        (
            |w| w.cron_schedule = "* * * * *".into(),
            "Scheduled workflow must not contain CronSchedule",
        ),
        (
            |w| w.workflow_id_reuse_policy = WorkflowIdReusePolicy::RejectDuplicate.into(),
            "Scheduled workflow must not contain WorkflowIDReusePolicy",
        ),
        (
            |w| w.search_attributes = attributes(&[("Unknown", "value")]),
            "",
        ),
    ];
    for (change, message) in cases {
        let mut start = started_workflow();
        change(&mut start);
        assert_contains(fixture.update(starting(start)).await, message);
    }
    let result = fixture.update(Schedule::default()).await;
    assert_invalid(
        result,
        "Only StartWorkflow action is supported for schedules",
    );
    fixture.assert_nothing_sent();

    let fixture = Fixture::new(&disabled("VERSIONING-OVERRIDE"));
    fixture.update(not_upgraded).await.unwrap();
}

/// `TestValidateScheduleTimeSkippingConfig` and `TestCreatePatchSchedule_TimeSkippingRoutingValidation`
#[tokio::test]
async fn checks_whether_a_schedule_may_skip_time() {
    const DENIED: &str = "schedule time skipping is not enabled for the namespace";
    let key = keys::CHASM_SCHEDULER_TIME_SKIPPING_ENABLED.key();
    let patch = |config| SchedulePatch {
        time_skipping_config: Some(config),
        ..Default::default()
    };
    let without = patch(TimeSkippingConfig {
        enabled: true,
        ..Default::default()
    });
    let forward = patch(TimeSkippingConfig {
        enabled: true,
        fast_forward_config: Some(FastForwardConfig {
            id: "fast-forward".into(),
            duration: hours(1),
            ..Default::default()
        }),
        ..Default::default()
    });
    for settings in [Vec::new(), with(v1(), key, Value::from(true))] {
        let fixture = Fixture::new(&settings);
        let result = fixture.create(schedule(), Some(forward.clone())).await;
        assert_denied(result, DENIED);
        assert_denied(fixture.patch(forward.clone()).await, DENIED);
        fixture.assert_nothing_sent();
    }

    let fixture = Fixture::new(&[(key, Value::from(true))]);
    let message = "schedule time_skipping_config: fast_forward_config is required when enabled";
    let result = fixture.create(schedule(), Some(without.clone())).await;
    assert_invalid(result, message);
    assert_invalid(fixture.patch(without).await, message);
    fixture.assert_nothing_sent();
    fixture.patch(SchedulePatch::default()).await.unwrap();
    let off = patch(TimeSkippingConfig::default());
    fixture.patch(off).await.unwrap();
    fixture.patch(forward.clone()).await.unwrap();
    fixture.create(schedule(), Some(forward)).await.unwrap();
    assert!(lock(&fixture.history.requests).signal.is_empty());
}

/// `TestPatchSchedule_TriggerImmediatelyScheduledTime`
#[tokio::test]
async fn triggers_have_a_time() {
    let fixture = Fixture::new(&v1());
    let before = to_proto_timestamp(chrono::Utc::now());
    let skip = ScheduleOverlapPolicy::Skip.into();
    let request = TriggerImmediatelyRequest {
        overlap_policy: skip,
        ..Default::default()
    };
    fixture.patch(trigger(request)).await.unwrap();
    let sent: SchedulePatch = fixture.signaled("patch");
    let sent = sent.trigger_immediately.unwrap();
    assert_eq!(sent.overlap_policy, skip);
    let time = sent.scheduled_time.unwrap();
    let after = to_proto_timestamp(chrono::Utc::now());
    let key = |t: &Timestamp| (t.seconds, t.nanos);
    assert!((key(&before)..=key(&after)).contains(&key(&time)));

    let patch = trigger(TriggerImmediatelyRequest {
        overlap_policy: skip,
        scheduled_time: Some(Timestamp {
            seconds: 1_672_574_400,
            nanos: 0,
        }),
    });
    fixture.patch(patch.clone()).await.unwrap();
    assert_eq!(fixture.signaled::<SchedulePatch>("patch"), patch);
    fixture.patch(SchedulePatch::default()).await.unwrap();
    let sent: SchedulePatch = fixture.signaled("patch");
    assert_eq!(sent, SchedulePatch::default());
}

/// `TestPatchSchedule_ValidationAndErrors` and `TestUpdateSchedule_ValidationAndErrors`
#[tokio::test]
async fn checks_requests() {
    const DENIED: &str = "Schedules are disabled on this namespace.";
    let request = PatchScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
        patch: Some(SchedulePatch::default()),
        ..Default::default()
    };
    let key = keys::FRONTEND_ENABLE_SCHEDULES.key();
    let fixture = Fixture::new(&[(key, Value::from(false))]);
    let handler = &fixture.handler;
    let result = handler.patch_schedule(Request::new(request.clone())).await;
    assert_denied(result, DENIED);
    assert_denied(fixture.update(schedule()).await, DENIED);
    assert_denied(fixture.create(schedule(), None).await, DENIED);
    assert_denied(handler.describe_schedule(describe()).await, DENIED);
    let list = ListSchedulesRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    };
    assert_denied(handler.list_schedules(Request::new(list)).await, DENIED);

    let fixture = Fixture::new(&[]);
    let handler = &fixture.handler;
    let result = handler.patch_schedule(Request::new(PatchScheduleRequest {
        patch: None,
        ..request.clone()
    }));
    assert_invalid(result.await, "Patch is not set on request.");
    let result = handler.patch_schedule(Request::new(PatchScheduleRequest {
        request_id: "a".repeat(1001),
        ..request.clone()
    }));
    assert_invalid(result.await, "RequestId length exceeds limit.");
    let result = fixture.patch(SchedulePatch {
        pause: "a".repeat(1001),
        ..Default::default()
    });
    assert_invalid(result.await, "Schedule notes exceeds limit.");
    let result = handler.patch_schedule(Request::new(PatchScheduleRequest {
        namespace: "invalid-namespace".into(),
        ..request
    }));
    assert!(result.await.is_err());
    let result = handler.create_schedule(Request::new(CreateScheduleRequest {
        request_id: String::new(),
        ..create()
    }));
    assert_invalid(result.await, "RequestId is not set on request.");
    fixture.assert_nothing_sent();
}

/// `TestValidateScheduleMatchingTimesTimestamps`
#[tokio::test]
async fn lists_matching_times() {
    let request = ListScheduleMatchingTimesRequest {
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
        start_time: Some(Timestamp::default()),
        end_time: Some(Timestamp::default()),
    };
    let fixture = Fixture::new(&[]);
    let list = |request| {
        fixture
            .handler
            .list_schedule_matching_times(Request::new(request))
    };
    let result = list(ListScheduleMatchingTimesRequest {
        start_time: malformed_time(0),
        ..request.clone()
    });
    assert_contains(result.await, "start time is not a valid timestamp");
    let result = list(ListScheduleMatchingTimesRequest {
        end_time: malformed_time(0),
        ..request.clone()
    });
    assert_contains(result.await, "end time is not a valid timestamp");
    fixture.assert_nothing_sent();

    let response = list(request.clone()).await.unwrap().into_inner();
    assert_eq!(response.start_time.len(), 1);
    assert!(lock(&fixture.history.requests).query.is_empty());

    // The schedule is a workflow.
    let answers = &fixture.scheduler.answers;
    let method = "list_schedule_matching_times";
    answers.push::<scheduler::ListScheduleMatchingTimesResponse>(method, Err(closed()));
    let times = ListScheduleMatchingTimesResponse {
        start_time: vec![Timestamp::default(); 2],
    };
    answer_query(&fixture, &times);
    let response = list(request.clone()).await.unwrap().into_inner();
    assert_eq!(response, times);
    let sent = lock(&fixture.history.requests).query.pop().unwrap();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    let sent = sent.request.unwrap();
    assert_eq!(sent.execution, workflow());
    let query = sent.query.unwrap();
    assert_eq!(query.query_type, "listMatchingTimes");
    let args = value::first(query.query_args.as_ref());
    let args: ListScheduleMatchingTimesRequest = value::to_message(args).unwrap();
    assert_eq!(args, request);
}

fn answer_query<T: Message + prost::Name>(fixture: &Fixture, message: &T) {
    let answer = history::QueryWorkflowResponse {
        response: Some(QueryWorkflowResponse {
            query_result: Some(value::single(value::message(message))),
            ..Default::default()
        }),
    };
    fixture.history.answers.push("query_workflow", Ok(answer));
}

#[tokio::test]
async fn creates_schedules_in_chasm() {
    let fixture = Fixture::new(&[]);
    let response = fixture.create(schedule(), None).await.unwrap();
    assert_eq!(response.into_inner().conflict_token, "token");
    let sent = lock(&fixture.scheduler.requests).create.pop().unwrap();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    let sent = sent.frontend_request.unwrap();
    assert_eq!(sent.schedule.unwrap().spec, Some(ScheduleSpec::default()));
    // The ID is also taken for workflows.
    let start = lock(&fixture.history.requests).start.pop().unwrap();
    let start = start.start_request.unwrap();
    assert_eq!(start.workflow_id, WORKFLOW_ID);
    assert_eq!(
        start.workflow_type.unwrap().name,
        "temporal-sys-dummy-workflow"
    );
    assert_eq!(start.request_id, "schedule-sentinel:request-id");
    let division = [("TemporalNamespaceDivision", "TemporalSchedulerSentinel")];
    assert_eq!(start.search_attributes, attributes(&division));

    let key = keys::ENABLE_CHASM_SCHEDULER_SENTINELS.key();
    let fixture = Fixture::new(&[(key, Value::from(false))]);
    fixture.create(schedule(), None).await.unwrap();
    assert!(lock(&fixture.history.requests).metadata.is_empty());
}

#[tokio::test]
async fn finds_existing_schedules() {
    const REGISTERED: &str = "schedule \"test-schedule\" is already registered";
    const BLOCKED: &str = "schedule \"test-schedule\": another creation is in progress or was interrupted, retry later";

    type Started = history::StartWorkflowExecutionResponse;
    let registered = |result: Result<Response<CreateScheduleResponse>, Status>| {
        let error = ServiceError::from(result.unwrap_err());
        let kind = error.kind();
        assert!(matches!(
            kind,
            ErrorKind::WorkflowExecutionAlreadyStarted(_)
        ));
        error.message().to_owned()
    };
    let start = "start_workflow_execution";
    let describe = "describe_workflow_execution";

    // For CHASM a workflow is in the way, which is a schedule or only a sentinel.
    let fixture = Fixture::new(&[]);
    let answers = &fixture.history.answers;
    answers.push::<Started>(start, Err(already_started()));
    answers.push(describe, described(description()));
    let result = fixture.create(schedule(), None).await;
    assert_eq!(registered(result), REGISTERED);
    assert!(lock(&fixture.scheduler.requests).create.is_empty());
    answers.push::<Started>(start, Err(already_started()));
    answers.push(describe, described(sentinel()));
    fixture.create(schedule(), None).await.unwrap();
    // The schedule itself.
    type Created = scheduler::CreateScheduleResponse;
    let answers = &fixture.scheduler.answers;
    let exists = ServiceError::already_exists("exists");
    answers.push::<Created>("create_schedule", Err(exists.into()));
    let result = fixture.create(schedule(), None).await;
    assert_eq!(registered(result), "exists");
    answers.push::<Created>("create_schedule", Err(closed()));
    let result = fixture.create(schedule(), None).await;
    assert_error(result, &ErrorKind::Unavailable, BLOCKED);

    // For workflows a schedule in CHASM is in the way.
    let fixture = Fixture::new(&v1());
    let answers = &fixture.scheduler.answers;
    let exists = ServiceError::already_exists("exists");
    answers.push::<scheduler::CreateSentinelResponse>("create_sentinel", Err(exists.into()));
    let result = fixture.create(schedule(), None).await;
    assert_eq!(registered(result), "exists");
    assert!(lock(&fixture.history.requests).start.is_empty());
    let answers = &fixture.history.answers;
    answers.push::<Started>(start, Err(already_started()));
    answers.push(describe, described(description()));
    let result = fixture.create(schedule(), None).await;
    assert_eq!(registered(result), REGISTERED);
    answers.push::<Started>(start, Err(already_started()));
    answers.push(describe, described(sentinel()));
    let result = fixture.create(schedule(), None).await;
    assert_error(result, &ErrorKind::Unavailable, BLOCKED);
}

#[tokio::test]
async fn creates_workflows_for_schedules() {
    let fixture = Fixture::new(&v1());
    // Older servers do not know sentinels.
    let unknown = Status::unimplemented("unknown method");
    let answers = &fixture.scheduler.answers;
    answers.push::<scheduler::CreateSentinelResponse>("create_sentinel", Err(unknown));
    let patch = SchedulePatch {
        pause: "notes".into(),
        ..Default::default()
    };
    let request = CreateScheduleRequest {
        initial_patch: Some(patch.clone()),
        memo: Some(Memo {
            fields: [text("memo", "value")].into(),
        }),
        search_attributes: attributes(&[("AliasForKeyword01", "value")]),
        ..create()
    };
    let result = fixture.handler.create_schedule(Request::new(request));
    let response = result.await.unwrap().into_inner();
    assert_eq!(response.conflict_token[..], [0, 0, 0, 0, 0, 0, 0, 1]);

    let sentinel = lock(&fixture.scheduler.requests).sentinel.pop().unwrap();
    let expected = scheduler::CreateSentinelRequest {
        namespace_id: NAMESPACE_ID.into(),
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
        request_id: "request-id".into(),
    };
    assert_eq!(sentinel, expected);
    let start = lock(&fixture.history.requests).start.pop().unwrap();
    assert_eq!(start.namespace_id, NAMESPACE_ID);
    let start = start.start_request.unwrap();
    assert_eq!(start.workflow_id, WORKFLOW_ID);
    assert_eq!(
        start.workflow_type.unwrap().name,
        "temporal-sys-scheduler-workflow"
    );
    assert_eq!(start.task_queue.unwrap().name, "temporal-sys-per-ns-tq");
    assert_eq!(start.request_id, "request-id");
    assert_eq!(start.identity, "identity");
    let expected = attributes(&[
        ("Keyword01", "value"),
        ("TemporalNamespaceDivision", "TemporalScheduler"),
    ]);
    assert_eq!(start.search_attributes, expected);
    let args = value::first(start.input.as_ref());
    let args: StartScheduleArgs = value::to_message(args).unwrap();
    assert_eq!(args.initial_patch, Some(patch));
    let state = args.state.unwrap();
    assert_eq!(state.schedule_id, SCHEDULE);
    assert_eq!(state.conflict_token, 1);
    let memo = start.memo.unwrap().fields;
    assert_eq!(Vec::from_iter(memo.keys()), ["ScheduleInfo", "memo"]);
    let info = ScheduleListInfo::decode(&memo["ScheduleInfo"].data[..]).unwrap();
    assert_eq!(info.workflow_type.unwrap().name, "workflow-type");
}

#[tokio::test]
async fn updates_schedules() {
    let fixture = Fixture::new(&[]);
    fixture.update(schedule()).await.unwrap();
    assert_eq!(lock(&fixture.scheduler.requests).update.len(), 1);
    assert!(lock(&fixture.history.requests).metadata.is_empty());

    // The schedule moved to a workflow.
    let answers = &fixture.scheduler.answers;
    answers.push::<scheduler::UpdateScheduleResponse>("update_schedule", Err(closed()));
    let request = UpdateScheduleRequest {
        conflict_token: vec![0, 0, 0, 0, 0, 0, 1, 2].into(),
        search_attributes: attributes(&[("AliasForKeyword01", "value")]),
        ..update()
    };
    let result = fixture.handler.update_schedule(Request::new(request));
    result.await.unwrap();
    let sent: FullUpdateRequest = fixture.signaled("update");
    assert_eq!(sent.conflict_token, 258);
    // The workflow gets the aliases.
    let expected = attributes(&[("AliasForKeyword01", "value")]);
    assert_eq!(sent.search_attributes, expected);
    let mut expected = started_workflow();
    expected.task_queue.as_mut().unwrap().kind =
        temporal_proto::temporal::api::enums::v1::TaskQueueKind::Normal.into();
    assert_eq!(sent.schedule.unwrap().action, starting(expected).action);

    answers.push::<scheduler::UpdateScheduleResponse>("update_schedule", Err(closed()));
    let request = UpdateScheduleRequest {
        memo: Some(Memo::default()),
        ..update()
    };
    let result = fixture.handler.update_schedule(Request::new(request));
    let message = "memo updates are not supported on workflow-backed schedules";
    assert_error(result.await, &ErrorKind::FailedPrecondition, message);

    // Other errors do not lead to the workflow.
    let error = Status::unavailable("no host");
    answers.push::<scheduler::UpdateScheduleResponse>("update_schedule", Err(error));
    let result = fixture.update(schedule()).await;
    assert_eq!(result.unwrap_err().message(), "no host");
}

#[tokio::test]
async fn describes_schedules() {
    let fixture = Fixture::new(&[]);
    let result = fixture.handler.describe_schedule(describe()).await;
    assert_eq!(result.unwrap().into_inner().conflict_token, "token");
    assert!(lock(&fixture.history.requests).metadata.is_empty());

    let fixture = Fixture::new(&v1());
    let info = WorkflowExecutionInfo {
        memo: Some(Memo {
            fields: [text("ScheduleInfo", "x"), text("memo", "value")].into(),
        }),
        search_attributes: attributes(&[
            ("Keyword01", "value"),
            ("TemporalNamespaceDivision", "TemporalScheduler"),
        ]),
        ..description()
    };
    let history = &fixture.history;
    let describe_method = "describe_workflow_execution";
    history.answers.push(describe_method, described(info));
    let run = |workflow_id: &str| WorkflowExecution {
        workflow_id: workflow_id.into(),
        run_id: "first".into(),
    };
    let mut answered = schedule();
    if let Some(Action::StartWorkflow(start)) =
        answered.action.as_mut().and_then(|a| a.action.as_mut())
    {
        start.search_attributes = attributes(&[("AliasForKeyword01", "value")]);
    }
    let answer = DescribeResponse {
        schedule: Some(answered),
        info: Some(ScheduleInfo {
            running_workflows: vec![run("running"), run("closed"), run("gone"), run("unknown")],
            ..Default::default()
        }),
        conflict_token: 3,
    };
    answer_query(&fixture, &answer);
    let state = |status: WorkflowExecutionStatus| history::GetMutableStateResponse {
        workflow_status: status.into(),
        first_execution_run_id: "first".into(),
        ..Default::default()
    };
    let state_method = "get_mutable_state";
    let answers = &history.answers;
    answers.push(state_method, Ok(state(WorkflowExecutionStatus::Running)));
    answers.push(state_method, Ok(state(WorkflowExecutionStatus::Completed)));
    for error in [Status::not_found("gone"), Status::unavailable("no host")] {
        answers.push::<history::GetMutableStateResponse>(state_method, Err(error));
    }
    let result = fixture.handler.describe_schedule(describe()).await;
    let response = result.unwrap().into_inner();
    assert_eq!(response.conflict_token[..], [0, 0, 0, 0, 0, 0, 0, 3]);
    let running = response.info.unwrap().running_workflows;
    assert_eq!(running, [run("running"), run("unknown")]);
    let memo = response.memo.unwrap().fields;
    assert_eq!(Vec::from_iter(memo.keys()), ["memo"]);
    histories::assert_aliased(response.search_attributes.as_ref());
    let action = response.schedule.unwrap().action.unwrap().action;
    let Some(Action::StartWorkflow(start)) = action else {
        panic!("no workflow");
    };
    histories::assert_aliased(start.search_attributes.as_ref());

    // The workflow is told that some are closed, in the background.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let signal = lock(&history.requests).signal.pop().unwrap();
    let signal = signal.signal_request.unwrap();
    assert_eq!(signal.signal_name, "refresh");
    assert_eq!(signal.workflow_execution, workflow());

    for info in [sentinel(), histories::description()] {
        history.answers.push(describe_method, described(info));
        let result = fixture.handler.describe_schedule(describe()).await;
        assert_error(
            result,
            &ErrorKind::NotFound(Default::default()),
            "schedule not found",
        );
    }
}

#[tokio::test]
async fn deletes_schedules_everywhere() {
    let request = DeleteScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: SCHEDULE.into(),
        identity: "identity".into(),
    };
    let fixture = Fixture::new(&[]);
    let delete = || {
        let request = Request::new(request.clone());
        fixture.handler.delete_schedule(request)
    };
    let missing = |message: &str| Status::from(ServiceError::not_found(message));
    let chasm = &fixture.scheduler.answers;
    let workflows = &fixture.history.answers;
    let fail_chasm = |error| {
        chasm.push::<scheduler::DeleteScheduleResponse>("delete_schedule", Err(error));
    };
    let fail_workflow = |error| {
        let method = "terminate_workflow_execution";
        workflows.push::<history::TerminateWorkflowExecutionResponse>(method, Err(error));
    };
    delete().await.unwrap();
    assert_eq!(lock(&fixture.scheduler.requests).delete.len(), 1);
    let sent = lock(&fixture.history.requests).terminate.pop().unwrap();
    let sent = sent.terminate_request.unwrap();
    assert_eq!(sent.workflow_execution, workflow());
    assert_eq!(sent.reason, "terminated by DeleteSchedule");
    assert_eq!(sent.identity, "identity");

    fail_chasm(missing("chasm"));
    delete().await.unwrap();
    fail_workflow(missing("workflow"));
    delete().await.unwrap();
    fail_chasm(missing("chasm"));
    fail_workflow(missing("workflow"));
    assert_eq!(delete().await.unwrap_err().message(), "workflow");
    fail_chasm(Status::unavailable("no host"));
    fail_workflow(missing("workflow"));
    assert_eq!(delete().await.unwrap_err().message(), "no host");
}

fn list_info() -> ScheduleListInfo {
    ScheduleListInfo {
        spec: Some(ScheduleSpec::default()),
        notes: "notes".into(),
        ..Default::default()
    }
}

/// The memo of a schedule that is a workflow.
fn list_memo() -> Option<Memo> {
    let info = payload::from_bytes(list_info().encode_to_vec());
    Some(Memo {
        fields: [("ScheduleInfo".to_owned(), info), text("memo", "value")].into(),
    })
}

const PAUSED: &str = "ScheduleId = 'a' AND TemporalSchedulePaused = true";

fn list(query: &str) -> Request<ListSchedulesRequest> {
    Request::new(ListSchedulesRequest {
        namespace: NAMESPACE.into(),
        maximum_page_size: 10,
        next_page_token: "token".into(),
        query: query.into(),
    })
}

#[tokio::test]
async fn lists_workflows_of_schedules() {
    let workflow = WorkflowExecutionInfo {
        execution: workflow(),
        memo: list_memo(),
        search_attributes: attributes(&[
            ("TemporalNamespaceDivision", "TemporalScheduler"),
            ("AliasForKeyword01", "value"),
        ]),
        ..Default::default()
    };
    let visibility = Visibility {
        workflows: Some(vec![workflow]),
        ..Default::default()
    };
    let fixture = Fixture::with(&v1(), visibility);
    let handler = &fixture.handler;
    let base = "TemporalNamespaceDivision = 'TemporalScheduler' AND ExecutionStatus = 'Running'";
    let response = handler.list_schedules(list("")).await.unwrap().into_inner();
    assert_eq!(response.next_page_token, "next");
    let entry = &response.schedules[0];
    assert_eq!(entry.schedule_id, SCHEDULE);
    assert_eq!(entry.info, Some(list_info()));
    let memo = &entry.memo.as_ref().unwrap().fields;
    assert_eq!(Vec::from_iter(memo.keys()), ["memo"]);
    let attributes = &entry.search_attributes.as_ref().unwrap().indexed_fields;
    assert_eq!(Vec::from_iter(attributes.keys()), ["AliasForKeyword01"]);
    let sent = lock(&fixture.visibility.lists).pop().unwrap();
    assert_eq!((sent.page_size, &*sent.query), (10, base));

    handler.list_schedules(list(PAUSED)).await.unwrap();
    let sent = lock(&fixture.visibility.lists).pop().unwrap();
    let filter = "WorkflowId = 'temporal-sys-scheduler:a' and TemporalSchedulePaused = true";
    assert_eq!(sent.query, format!("{base} AND ({filter})"));

    let request = CountSchedulesRequest {
        namespace: NAMESPACE.into(),
        query: String::new(),
    };
    let result = handler.count_schedules(Request::new(request)).await;
    let response = result.unwrap().into_inner();
    assert_eq!((response.count, response.groups.len()), (5, 1));
    assert_eq!(lock(&fixture.visibility.counts)[0].query, base);
}

#[tokio::test]
async fn lists_schedules_in_both_places() {
    let in_chasm = VisibilityExecutionInfo {
        business_id: "in-chasm".into(),
        chasm_memo: Some(value::message(&list_info())),
        ..Default::default()
    };
    let as_workflow = VisibilityExecutionInfo {
        business_id: WORKFLOW_ID.into(),
        memo: list_memo(),
        ..Default::default()
    };
    let visibility = Visibility {
        chasm_executions: vec![in_chasm, as_workflow],
        ..Default::default()
    };
    let fixture = Fixture::with(&[], visibility);
    let handler = &fixture.handler;
    let archetype = scheduler_archetype_id();
    let base = format!(
        "((TemporalNamespaceDivision = 'TemporalScheduler' AND TemporalSystemExecutionStatus = 'Running') OR (TemporalNamespaceDivision = '{archetype}' AND ExecutionStatus = 'Running'))"
    );
    let response = handler.list_schedules(list(PAUSED)).await.unwrap();
    let response = response.into_inner();
    let ids: Vec<_> = response.schedules.iter().map(|s| &s.schedule_id).collect();
    assert_eq!(ids, ["in-chasm", SCHEDULE]);
    for entry in &response.schedules {
        assert_eq!(entry.info, Some(list_info()));
    }
    let memo = &response.schedules[1].memo.as_ref().unwrap().fields;
    assert_eq!(Vec::from_iter(memo.keys()), ["memo"]);
    let sent = lock(&fixture.visibility.chasm_lists).pop().unwrap();
    assert_eq!((sent.archetype_id, sent.page_size), (archetype, 10));
    let filter = "(WorkflowId = 'temporal-sys-scheduler:a' or WorkflowId = 'a') and TemporalSchedulePaused = true";
    assert_eq!(sent.query, format!("{base} AND ({filter})"));
    let result = handler.list_schedules(list("ExecutionDuration > '1s'"));
    let message = "invalid query filter for schedules: cannot filter on \"ExecutionDuration\"";
    assert_invalid(result.await, message);

    let request = CountSchedulesRequest {
        namespace: NAMESPACE.into(),
        query: " ".into(),
    };
    let result = handler.count_schedules(Request::new(request)).await;
    let response = result.unwrap().into_inner();
    assert_eq!((response.count, response.groups.len()), (7, 1));
    assert_eq!(lock(&fixture.visibility.chasm_counts)[0].query, base);
}

#[tokio::test]
async fn old_deployments_are_gone() {
    let (handler, _) = handler(&[]);
    let request = ListDeploymentsRequest::default();
    let result = handler.list_deployments(Request::new(request)).await;
    assert_eq!(result.unwrap_err().code(), tonic::Code::Unimplemented);
}
