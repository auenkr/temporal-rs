//! `scenario` runs the same steps as `evals/chasm/live_tree_test.go.txt`, which records everything
//! that Go persists.

use chrono::TimeDelta;
use prost_types::Any as ProtoAny;
use temporal_common::metrics::Handler;
use temporal_common::timestamp::{from_proto_timestamp, to_proto_timestamp};
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::common::v1::{Payload, Principal};
use temporal_proto::temporal::api::enums::v1::{
    IndexedValueType, WorkflowExecutionStatus as Status,
};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as ExecutionState;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNode as ProtoNode, ChasmTaskInfo, WorkflowExecutionInfo, WorkflowExecutionState as Data,
};

use super::*;
use crate::backend::{PhysicalTask, SideEffectCategory, WorkflowBackend};
use crate::component::{ComponentField, ComponentMap, DataField, LifecycleState};
use crate::component_ref::ExecutionKey;
use crate::registry::Library;
use crate::scheduler::Tweakables;
use crate::search_attribute::{SearchAttribute, SearchAttributeKey};
use crate::task::{PureTaskHandler, SideEffectTaskHandler, Singleton, TaskInvocation, TaskType};
use crate::visibility::{self, Visibility};

type Result<T, E = ServiceError> = std::result::Result<T, E>;

struct Root;
struct Sub1;
struct Sub11;
struct Sub2;

const SUB_COMPONENT1: ComponentField<Sub1> = ComponentField::new("SubComponent1");
const SUB_DATA1: DataField<Data> = DataField::new("SubData1");
const SUB_COMPONENTS: ComponentMap<String, Sub1> = ComponentMap::new("SubComponents");
const PENDING_ACTIVITIES: ComponentMap<i64, Sub1> = ComponentMap::new("PendingActivities");
const VISIBILITY: ComponentField<Visibility> = ComponentField::new("Visibility");

const SUB_COMPONENT11: ComponentField<Sub11> = ComponentField::new("SubComponent11");
const SUB_COMPONENT11_2: ComponentField<Sub11> = ComponentField::new("SubComponent11_2");
const SUB_DATA11: DataField<Data> = DataField::new("SubData11");
const ROOT_POINTER: ComponentField<Root> = ComponentField::new("RootPointer");
const SIBLING_POINTER: ComponentField<Sub11> = ComponentField::new("SubComponent11Pointer");

const GRANDPARENT_POINTER: ComponentField<Root> = ComponentField::new("GrandparentPointer");
const PARENT_POINTER: ComponentField<Sub1> = ComponentField::new("ParentComponentPtr");

fn lifecycle(data: &Data) -> LifecycleState {
    match data.status() {
        Status::Unspecified | Status::Running => LifecycleState::Running,
        Status::TimedOut => LifecycleState::Paused,
        Status::Completed | Status::ContinuedAsNew => LifecycleState::Completed,
        _ => LifecycleState::Failed,
    }
}

impl Component for Root {
    type Data = Data;

    const FIELDS: &'static [&'static str] = &[
        SUB_COMPONENT1.name(),
        "SubComponent2",
        SUB_DATA1.name(),
        SUB_COMPONENTS.name(),
        PENDING_ACTIVITIES.name(),
        SIBLING_POINTER.name(),
        "SubComponent11Pointer2",
        "SubComponentInterfacePointer",
        VISIBILITY.name(),
    ];

    fn lifecycle_state(ctx: &Context<'_>, this: Handle<Self>) -> Result<LifecycleState> {
        Ok(lifecycle(ctx.data(this)?))
    }

    fn search_attributes(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<Option<Vec<SearchAttribute>>> {
        const START_TIME: SearchAttributeKey = SearchAttributeKey::new(
            "StartTimeSAKey",
            "TemporalDatetime01",
            IndexedValueType::Datetime,
        );
        const RUN_ID: SearchAttributeKey =
            SearchAttributeKey::predefined("RunIdSAKey", IndexedValueType::Keyword);
        let data = ctx.data(this)?;
        Ok(Some(vec![
            START_TIME.value(from_proto_timestamp(data.start_time.as_ref())),
            RUN_ID.value(data.run_id.clone()),
        ]))
    }

    fn memo(ctx: &Context<'_>, this: Handle<Self>) -> Result<Option<ProtoAny>> {
        ProtoAny::from_msg(ctx.data(this)?)
            .map(Some)
            .map_err(|error| internal(error.to_string()))
    }

    fn terminate(
        ctx: &mut MutableContext<'_>,
        this: Handle<Self>,
        _request: &TerminateRequest,
    ) -> Result<()> {
        ctx.data_mut(this)?.set_status(Status::Failed);
        Ok(())
    }
}

impl Component for Sub1 {
    type Data = Data;

    const FIELDS: &'static [&'static str] = &[
        SUB_COMPONENT11.name(),
        SUB_COMPONENT11_2.name(),
        SUB_DATA11.name(),
        ROOT_POINTER.name(),
    ];

    fn lifecycle_state(ctx: &Context<'_>, this: Handle<Self>) -> Result<LifecycleState> {
        Ok(lifecycle(ctx.data(this)?))
    }
}

impl Component for Sub11 {
    type Data = Data;

    const FIELDS: &'static [&'static str] = &[GRANDPARENT_POINTER.name(), PARENT_POINTER.name()];

    fn lifecycle_state(ctx: &Context<'_>, this: Handle<Self>) -> Result<LifecycleState> {
        Ok(lifecycle(ctx.data(this)?))
    }
}

impl Component for Sub2 {
    type Data = Data;

    fn lifecycle_state(_ctx: &Context<'_>, _this: Handle<Self>) -> Result<LifecycleState> {
        Ok(LifecycleState::Running)
    }
}

fn text(data: &[u8]) -> &str {
    std::str::from_utf8(data).unwrap()
}

/// A task is valid until the run ID of its component contains the data of the task.
fn valid<C: Component<Data = Data>>(
    ctx: &Context<'_>,
    component: Handle<C>,
    data: &[u8],
) -> Result<bool> {
    Ok(!ctx.data(component)?.run_id.contains(text(data)))
}

macro_rules! side_effect_tasks {
    ($($name:ident for $component:ty;)*) => {
        $(struct $name;

        impl TaskHandler for $name {
            type Component = $component;
            type Task = Payload;
        }

        impl SideEffectTaskHandler for $name {
            fn validate(
                &self,
                ctx: &Context<'_>,
                component: Handle<$component>,
                _invocation: &TaskInvocation,
                task: &Payload,
            ) -> Result<bool> {
                valid(ctx, component, &task.data)
            }
        })*
    };
}

side_effect_tasks! {
    RootSideEffect for Root;
    ReplaceSideEffect for Sub1;
    IgnoreSideEffect for Sub1;
}

macro_rules! empty_tasks {
    ($($name:ident for $component:ty;)*) => {
        $(struct $name;

        impl TaskHandler for $name {
            type Component = $component;
            type Task = ();
        }

        impl SideEffectTaskHandler for $name {
            fn validate(
                &self,
                ctx: &Context<'_>,
                component: Handle<$component>,
                _invocation: &TaskInvocation,
                _task: &(),
            ) -> Result<bool> {
                valid(ctx, component, b"[none]")
            }
        })*
    };
}

empty_tasks! {
    Outbound for Sub1;
    Discardable for Sub11;
}

macro_rules! pure_tasks {
    ($($name:ident for $component:ty: $execute:expr;)*) => {
        $(struct $name;

        impl TaskHandler for $name {
            type Component = $component;
            type Task = Payload;
        }

        impl PureTaskHandler for $name {
            fn validate(
                &self,
                ctx: &Context<'_>,
                component: Handle<$component>,
                _invocation: &TaskInvocation,
                task: &Payload,
            ) -> Result<bool> {
                valid(ctx, component, &task.data)
            }

            fn execute(
                &self,
                ctx: &mut MutableContext<'_>,
                component: Handle<$component>,
                _attributes: &TaskAttributes,
                task: &Payload,
            ) -> Result<()> {
                $execute(ctx, component, text(&task.data))
            }
        })*
    };
}

fn append(ctx: &mut MutableContext<'_>, component: Handle<Sub1>, task: &str) -> Result<()> {
    ctx.data_mut(component)?.run_id += task;
    Ok(())
}

fn execute_root(ctx: &mut MutableContext<'_>, root: Handle<Root>, task: &str) -> Result<()> {
    ctx.data_mut(root)?.run_id += task;
    if task == "[chain]" {
        let key = "chained".to_owned();
        ctx.insert_component(root, SUB_COMPONENTS, &key, named("chained"))?;
        ctx.add_task::<RootPure>(root, TaskAttributes::immediate(), payload("[more]"))?;
    }
    Ok(())
}

pure_tasks! {
    RootPure for Root: execute_root;
    ReplacePure for Sub1: append;
    IgnorePure for Sub1: append;
}

fn registry() -> Arc<Registry> {
    let mut registry = Registry::default();
    let tests = Library::new("TestLibrary")
        .component(ComponentType::new::<Root>("test_component").record_principals(|_| true))
        .component(ComponentType::new::<Sub1>("test_sub_component_1"))
        .component(ComponentType::new::<Sub11>("test_sub_component_11"))
        .component(ComponentType::new::<Sub2>("test_sub_component_2"))
        .task(TaskType::side_effect("test_side_effect_task", RootSideEffect).count_metric(1000))
        .task(TaskType::side_effect(
            "test_discardable_side_effect_task",
            Discardable,
        ))
        .task(TaskType::side_effect(
            "test_outbound_side_effect_task",
            Outbound,
        ))
        .task(TaskType::pure("test_pure_task", RootPure).count_metric(1000))
        .task(
            TaskType::side_effect("test_singleton_replace_side_effect_task", ReplaceSideEffect)
                .singleton(Singleton::Replace),
        )
        .task(
            TaskType::side_effect("test_singleton_ignore_side_effect_task", IgnoreSideEffect)
                .singleton(Singleton::Ignore),
        )
        .task(
            TaskType::pure("test_singleton_replace_pure_task", ReplacePure)
                .singleton(Singleton::Replace),
        )
        .task(
            TaskType::pure("test_singleton_ignore_pure_task", IgnorePure)
                .singleton(Singleton::Ignore),
        );
    registry.register(tests).unwrap();
    registry.register(visibility::library()).unwrap();
    Arc::new(registry)
}

pub(crate) struct Backend {
    pub state: Data,
    info: WorkflowExecutionInfo,
    namespace: Namespace,
    metrics: Handler,
    pub now: DateTime<Utc>,
    pub scheduler: Tweakables,
    skip_persistence: bool,
    version: i64,
    transition: i64,
    committed: Option<VersionedTransition>,
    next_event_id: i64,
    /// What the tree did since the last transaction.
    pub calls: Vec<Line>,
}

impl Backend {
    pub fn new(skip_persistence: bool) -> Self {
        Self {
            state: Default::default(),
            info: Default::default(),
            namespace: Namespace::default(),
            metrics: Handler::noop(),
            now: base(),
            scheduler: Tweakables::default(),
            skip_persistence,
            version: 1,
            transition: 0,
            committed: None,
            next_event_id: 5,
            calls: Vec::new(),
        }
    }

    /// Call this after a transaction was closed. Returns what the tree did in it.
    pub fn commit(&mut self) -> Vec<Line> {
        self.transition += 1;
        self.committed = Some(VersionedTransition {
            namespace_failover_version: self.version,
            transition_count: self.transition,
        });
        std::mem::take(&mut self.calls)
    }
}

impl NodeBackend for Backend {
    fn execution_key(&self) -> ExecutionKey {
        ExecutionKey {
            namespace_id: "namespace".into(),
            business_id: "business".into(),
            run_id: "run".into(),
        }
    }

    fn execution_info(&self) -> &WorkflowExecutionInfo {
        &self.info
    }

    fn execution_state(&self) -> &Data {
        &self.state
    }

    fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    fn now(&self) -> DateTime<Utc> {
        self.now
    }

    fn metrics(&self) -> &Handler {
        &self.metrics
    }

    fn current_version(&self) -> i64 {
        self.version
    }

    fn next_transition_count(&self) -> i64 {
        self.transition + 1
    }

    fn current_versioned_transition(&self) -> Option<VersionedTransition> {
        self.committed
    }

    fn skip_persistence_enabled(&self) -> bool {
        self.skip_persistence
    }

    fn task_count_alert_threshold(&self, _task_type: &str) -> i64 {
        0
    }

    fn dlq_pure_task_on_validation(&self) -> bool {
        false
    }

    fn scheduler_tweakables(&self) -> Tweakables {
        self.scheduler
    }

    fn update_state_status(&mut self, state: ExecutionState, status: Status) -> Result<bool> {
        self.calls.push(Line::State(state as i32, status as i32));
        let changed = self.state.state() != state || self.state.status() != status;
        self.state.set_state(state);
        self.state.set_status(status);
        Ok(changed)
    }

    fn add_task(&mut self, task: PhysicalTask) {
        self.calls.push(match task {
            PhysicalTask::SideEffect {
                category,
                scheduled_time,
                destination,
                info,
            } => Line::SideEffect {
                category: match category {
                    SideEffectCategory::Transfer => "transfer",
                    SideEffectCategory::Timer => "timer",
                    SideEffectCategory::Outbound => "outbound",
                    SideEffectCategory::Visibility => "visibility",
                }
                .into(),
                time: scheduled_time.map(nanos),
                destination,
                info: *info,
            },
            PhysicalTask::Pure {
                scheduled_time,
                archetype_id,
            } => Line::Pure(scheduled_time.map(nanos), archetype_id),
        });
    }

    fn delete_physical_pure_tasks(&mut self, up_to: Option<DateTime<Utc>>) {
        self.calls.push(Line::Prune(up_to.map(nanos)));
    }

    fn workflow(&mut self) -> Option<&mut dyn WorkflowBackend> {
        Some(self)
    }
}

impl WorkflowBackend for Backend {
    fn add_history_event(&mut self, event: HistoryEvent) -> Result<HistoryEvent> {
        let event = HistoryEvent {
            event_id: self.next_event_id,
            version: self.version,
            event_time: event.event_time.or(Some(to_proto_timestamp(self.now))),
            ..event
        };
        self.next_event_id += 1;
        self.calls.push(Line::Event(Box::new(event.clone())));
        Ok(event)
    }

    fn has_any_buffered_event(&self, _filter: &dyn Fn(&HistoryEvent) -> bool) -> bool {
        false
    }

    fn generate_event_load_token(&self, event: &HistoryEvent) -> Result<Vec<u8>> {
        Ok(format!("token-{}", event.event_id).into_bytes())
    }
}

fn nanos(time: DateTime<Utc>) -> i64 {
    time.timestamp_nanos_opt().unwrap()
}

/// One effect of a transaction.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Line {
    Node(String, Box<ProtoNode>),
    Deleted(String),
    State(i32, i32),
    Prune(Option<i64>),
    SideEffect {
        category: String,
        time: Option<i64>,
        destination: String,
        info: ChasmTaskInfo,
    },
    Pure(Option<i64>, u32),
    Event(Box<HistoryEvent>),
}

/// What a transaction did, and whether the tree was clean before it.
#[derive(Debug, PartialEq)]
pub(crate) struct Step {
    pub name: String,
    pub clean: bool,
    pub lines: Vec<Line>,
}

/// Go visits siblings in random order.
pub(crate) fn sort(lines: &mut [Line]) {
    lines.sort_by_cached_key(|line| format!("{line:?}"));
}

fn parse(recorded: &str) -> Vec<Step> {
    fn bytes(hex: &str) -> Vec<u8> {
        let hex = hex.strip_prefix('x').unwrap();
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
    let string = |hex: &str| String::from_utf8(bytes(hex)).unwrap();
    let time = |time: &str| match time {
        "all" | "immediate" => None,
        nanos => Some(nanos.parse().unwrap()),
    };
    let mut steps: Vec<Step> = Vec::new();
    for line in recorded.lines() {
        let (kind, rest) = line.split_once(' ').unwrap();
        if kind == "step" {
            let (name, clean) = rest.rsplit_once(' ').unwrap();
            steps.push(Step {
                name: name.into(),
                clean: clean.parse().unwrap(),
                lines: Vec::new(),
            });
            continue;
        }
        let parts: Vec<_> = rest.split(' ').collect();
        let line = match (kind, &parts[..]) {
            ("node", &[path, node]) => {
                let node = ProtoNode::decode(&bytes(node)[..]).unwrap();
                Line::Node(string(path), Box::new(node))
            }
            ("deleted", &[path]) => Line::Deleted(string(path)),
            ("state", &[state, status]) => {
                Line::State(state.parse().unwrap(), status.parse().unwrap())
            }
            ("prune", &[at]) => Line::Prune(time(at)),
            ("side", &[category, at, destination, info]) => Line::SideEffect {
                category: category.into(),
                time: time(at),
                destination: string(destination),
                info: ChasmTaskInfo::decode(&bytes(info)[..]).unwrap(),
            },
            ("pure", &[at, archetype]) => Line::Pure(time(at), archetype.parse().unwrap()),
            ("event", &[event]) => {
                Line::Event(Box::new(HistoryEvent::decode(&bytes(event)[..]).unwrap()))
            }
            _ => panic!("unexpected line {line}"),
        };
        steps.last_mut().unwrap().lines.push(line);
    }
    for step in &mut steps {
        sort(&mut step.lines);
    }
    steps
}

pub(crate) fn node_lines(nodes: &BTreeMap<String, ChasmNode>) -> impl Iterator<Item = Line> + '_ {
    nodes.iter().map(|(path, node)| {
        Line::Node(
            path.clone(),
            Box::new(ProtoNode {
                metadata: Some(node.metadata.clone().into_message()),
                data: node.data.clone().map(Into::into),
            }),
        )
    })
}

pub(crate) fn base() -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000, 0).unwrap()
}

pub(crate) fn seconds(seconds: i64) -> DateTime<Utc> {
    base() + TimeDelta::seconds(seconds)
}

fn at(time: i64) -> TaskAttributes {
    TaskAttributes::at(seconds(time))
}

fn payload(data: &'static str) -> Payload {
    Payload {
        data: data.into(),
        ..Default::default()
    }
}

fn named(name: &str) -> Data {
    Data {
        create_request_id: name.into(),
        ..Default::default()
    }
}

/// An execution in one cluster.
struct Execution {
    tree: Tree,
    backend: Backend,
    active: bool,
}

impl Execution {
    /// Go's `testComponentTree` with visibility and tasks.
    fn create(skip_persistence: bool, now: DateTime<Utc>) -> Self {
        let mut backend = Backend::new(skip_persistence);
        backend.now = now;
        let tree = Tree::create::<Root>(registry(), &backend, named("component-data")).unwrap();
        let mut execution = Self {
            tree,
            backend,
            active: true,
        };
        execution.root(|ctx, root| {
            let child = ctx.set_component(root, SUB_COMPONENT1, named("sub-component1-data"))?;
            ctx.set_component(
                child,
                SUB_COMPONENT11,
                named("sub-component1-sub-component11-data"),
            )?;
            ctx.set_data(child, SUB_DATA11, named("sub-component1-sub-data11"))?;
            ctx.set_data(root, SUB_DATA1, named("sub-data1"))?;
            visibility::create(ctx, root, VISIBILITY, BTreeMap::new(), BTreeMap::new())?;
            ctx.add_task::<RootSideEffect>(root, TaskAttributes::immediate(), payload("[a]"))?;
            ctx.add_task::<RootPure>(root, at(60), payload("[p1]"))
        });
        execution
    }

    fn try_update<C: Component>(
        &mut self,
        path: &[&str],
        intent: Intent,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<C>) -> Result<()>,
    ) -> Result<()> {
        let reference = ComponentRef {
            path: path.iter().map(|&name| name.into()).collect(),
            ..Default::default()
        };
        self.tree
            .update(&mut self.backend, &reference, intent, update)
    }

    fn root(&mut self, update: impl FnOnce(&mut MutableContext<'_>, Handle<Root>) -> Result<()>) {
        self.try_update(&[], Intent::Progress, update).unwrap();
    }

    fn sub1(&mut self, update: impl FnOnce(&mut MutableContext<'_>, Handle<Sub1>) -> Result<()>) {
        self.try_update(&["SubComponent1"], Intent::Progress, update)
            .unwrap();
    }

    fn sub11(&mut self, update: impl FnOnce(&mut MutableContext<'_>, Handle<Sub11>) -> Result<()>) {
        let path = ["SubComponent1", "SubComponent11"];
        self.try_update(&path, Intent::Progress, update).unwrap();
    }

    fn run_due(&mut self, time: DateTime<Utc>) -> usize {
        self.tree
            .run_due_pure_tasks(&mut self.backend, time)
            .unwrap()
    }

    fn try_close(&mut self) -> Result<Mutation> {
        let principal = Principal {
            r#type: "user".into(),
            name: format!("caller-{}", self.backend.transition),
            ..Default::default()
        };
        self.tree
            .close(&mut self.backend, self.active.then_some(&principal))
    }

    /// Returns the mutation and everything that the transaction did.
    fn close(&mut self) -> (Mutation, Vec<Line>) {
        let mutation = self.try_close().unwrap();
        assert!(!self.tree.is_dirty());
        let mut lines = self.backend.commit();
        lines.extend(node_lines(&mutation.updated));
        lines.extend(mutation.deleted.iter().cloned().map(Line::Deleted));
        sort(&mut lines);
        (mutation, lines)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Clean {
    Never,
    Skip,
    Verify,
}

struct Scenario {
    skip: bool,
    clean: Clean,
    now: DateTime<Utc>,
    active: Execution,
    passive: Option<Execution>,
    steps: Vec<Step>,
}

impl Scenario {
    fn record(&mut self, name: &str, clean: bool, lines: Vec<Line>) {
        let mode = format!("{:?}", self.clean).to_lowercase();
        self.steps.push(Step {
            name: format!("{}/{mode}/{name}", self.skip),
            clean,
            lines,
        });
    }

    /// Runs a step, and applies what it persisted to another cluster.
    fn step(&mut self, name: &str, change: impl FnOnce(&mut Execution)) {
        self.now += TimeDelta::seconds(1);
        self.active.backend.now = self.now;
        change(&mut self.active);
        let clean = self.clean != Clean::Never
            && self
                .active
                .tree
                .close_if_clean(self.clean == Clean::Verify)
                .unwrap();
        if clean && self.clean == Clean::Skip {
            self.record(name, clean, Vec::new());
            return;
        }
        let (mutation, lines) = self.active.close();
        self.record(name, clean, lines);

        let mut backend = Backend::new(self.skip);
        let source = &self.active.backend;
        backend.now = self.now;
        backend.state = source.state.clone();
        backend.version = source.version;
        backend.transition = source.transition - 1;
        let mut passive = match self.passive.take() {
            Some(mut passive) => {
                backend.committed = passive.backend.committed;
                passive.tree.apply_mutation(&backend, mutation).unwrap();
                Execution { backend, ..passive }
            }
            None => Execution {
                tree: Tree::load(registry(), &backend, mutation.updated).unwrap(),
                backend,
                active: false,
            },
        };
        let (_, lines) = passive.close();
        self.passive = Some(passive);
        self.record(&format!("{name}/passive"), false, lines);
    }
}

fn scenario(skip: bool, clean: Clean) -> Vec<Step> {
    let now = base();
    let mut s = Scenario {
        skip,
        clean,
        now,
        active: Execution::create(skip, now + TimeDelta::seconds(1)),
        passive: None,
        steps: Vec::new(),
    };
    s.step("create", |_| {});
    s.step("nothing", |_| {});
    s.step("read root", |t| t.root(|_, _| Ok(())));
    s.step("read child", |t| {
        t.root(|ctx, root| ctx.component(root, SUB_COMPONENT1).map(|_| ()));
    });
    s.step("read child only", |t| t.sub1(|_, _| Ok(())));
    s.step("read parent", |t| {
        t.sub11(|ctx, this| ctx.parent::<Sub1, _>(this).map(|_| ()));
    });
    s.step("read data", |t| {
        t.root(|ctx, root| ctx.data_field(root, SUB_DATA1).map(|_| ()));
    });
    s.step("change child", |t| {
        t.sub1(|ctx, this| {
            ctx.data_mut(this)?.run_id = "changed".into();
            ctx.add_task::<Outbound>(this, TaskAttributes::to("destination"), ())?;
            ctx.add_task::<ReplaceSideEffect>(this, TaskAttributes::immediate(), payload("[r1]"))?;
            ctx.add_task::<IgnoreSideEffect>(this, TaskAttributes::immediate(), payload("[i1]"))?;
            ctx.add_task::<ReplacePure>(this, at(50), payload("[s1]"))?;
            ctx.add_task::<IgnorePure>(this, at(40), payload("[s2]"))
        });
    });
    s.step("add tasks", |t| {
        t.sub1(|ctx, this| {
            ctx.add_task::<ReplaceSideEffect>(this, at(55), payload("[r2]"))?;
            ctx.add_task::<IgnoreSideEffect>(this, TaskAttributes::immediate(), payload("[i2]"))?;
            ctx.add_task::<ReplacePure>(this, at(30), payload("[s3]"))?;
            ctx.add_task::<IgnorePure>(this, at(20), payload("[s4]"))?;
            ctx.add_task::<ReplaceSideEffect>(this, TaskAttributes::immediate(), payload("changed"))
        });
    });
    s.step("invalidate task", |t| {
        t.sub1(|ctx, this| append(ctx, this, "[i1]"));
    });
    s.step("change data", |t| {
        t.root(|ctx, root| {
            let child = ctx.component(root, SUB_COMPONENT1)?.unwrap();
            ctx.data_field(child, SUB_DATA11)?.unwrap().run_id = "changed".into();
            Ok(())
        });
    });
    s.step("insert items", |t| {
        t.root(|ctx, root| {
            for (key, name) in [("a", "a"), ("b/2", "b"), ("c$3", "c")] {
                ctx.insert_component(root, SUB_COMPONENTS, &key.to_owned(), named(name))?;
            }
            for (key, name) in [(1, "1"), (2, "2")] {
                ctx.insert_component(root, PENDING_ACTIVITIES, &key, named(name))?;
            }
            Ok(())
        });
    });
    s.step("change items", |t| {
        t.root(|ctx, root| {
            let item = ctx.item(root, SUB_COMPONENTS, &"a".to_owned())?.unwrap();
            ctx.data_mut(item)?.run_id = "changed".into();
            ctx.remove_item(root, SUB_COMPONENTS, &"b/2".to_owned())?;
            ctx.insert_component(root, SUB_COMPONENTS, &"d".to_owned(), named("d"))?;
            Ok(())
        });
    });
    s.step("read item", |t| {
        t.root(|ctx, root| {
            ctx.item(root, SUB_COMPONENTS, &"c$3".to_owned())?.unwrap();
            Ok(())
        });
    });
    s.step("remove items", |t| {
        t.root(|ctx, root| {
            ctx.remove_item(root, PENDING_ACTIVITIES, &1)?;
            ctx.remove_item(root, PENDING_ACTIVITIES, &2)
        });
    });
    s.step("add pointers", |t| {
        t.root(|ctx, root| {
            let child = ctx.component(root, SUB_COMPONENT1)?.unwrap();
            let grandchild = ctx.component(child, SUB_COMPONENT11)?.unwrap();
            ctx.point_to_component(child, ROOT_POINTER, root)?;
            ctx.point_to_component(grandchild, GRANDPARENT_POINTER, root)
        });
    });
    s.step("read pointer", |t| {
        t.sub11(|ctx, this| {
            ctx.component(this, GRANDPARENT_POINTER)?.unwrap();
            Ok(())
        });
    });
    s.step("point to data", |t| {
        t.root(|ctx, root| {
            let child = ctx.component(root, SUB_COMPONENT1)?.unwrap();
            // Go gets the data for this.
            ctx.data_field(child, SUB_DATA11)?.unwrap();
            ctx.point_to_data(root, SUB_DATA1, child, SUB_DATA11)
        });
    });
    s.step("reload", |t| {
        t.tree = Tree::load(registry(), &t.backend, t.tree.snapshot(None)).unwrap();
    });
    s.step("change through pointer", |t| {
        t.root(|ctx, root| {
            ctx.data_field(root, SUB_DATA1)?.unwrap().run_id += "again";
            Ok(())
        });
    });
    s.step("add child", |t| {
        t.sub1(|ctx, this| {
            ctx.set_component(this, SUB_COMPONENT11_2, named("second"))
                .map(|_| ())
        });
    });
    s.step("add task to grandchild", |t| {
        let path = ["SubComponent1", "SubComponent11_2"];
        t.try_update(&path, Intent::Progress, |ctx, this| {
            ctx.add_task::<Discardable>(this, TaskAttributes::immediate(), ())
        })
        .unwrap();
    });
    s.step("replace child", |t| {
        t.sub1(|ctx, this| {
            ctx.set_component(this, SUB_COMPONENT11, named("replaced"))
                .map(|_| ())
        });
    });
    s.step("remove child", |t| {
        t.sub1(|ctx, this| ctx.remove_component(this, SUB_COMPONENT11_2));
    });
    s.step("immediate tasks", |t| {
        t.root(|ctx, root| {
            ctx.add_task::<RootPure>(root, TaskAttributes::immediate(), payload("[chain]"))
        });
    });
    s.step("not due", |t| {
        t.run_due(t.backend.now);
    });
    s.step("due", |t| {
        t.run_due(seconds(45));
    });
    s.step("due again", |t| {
        t.run_due(seconds(60));
    });
    s.active.backend.version = 12;
    s.step("failover", |t| {
        t.sub1(|ctx, this| {
            ctx.data_mut(this)?.run_id = "version".into();
            ctx.add_task::<ReplaceSideEffect>(this, TaskAttributes::immediate(), payload("[r3]"))
        });
    });
    s.step("request ID", |t| {
        t.tree
            .attach_request_id(&t.backend, "request".into(), 0, 0)
            .unwrap();
    });
    s.step("refresh", |t| t.tree.refresh_tasks());
    s.step("add root task", |t| {
        t.root(|ctx, root| ctx.add_task::<RootPure>(root, at(100), payload("[p2]")));
    });
    s.step("pause", |t| {
        t.root(|ctx, root| {
            ctx.data_mut(root)?.set_status(Status::TimedOut);
            Ok(())
        });
    });
    s.step("change paused", |t| {
        t.sub1(|ctx, this| {
            ctx.data_mut(this)?.run_id = "paused".into();
            ctx.add_task::<ReplaceSideEffect>(this, TaskAttributes::immediate(), payload("[r4]"))
        });
    });
    s.step("unpause", |t| {
        t.root(|ctx, root| {
            ctx.data_mut(root)?.set_status(Status::Running);
            ctx.add_task::<RootPure>(root, at(110), payload("[p3]"))
        });
    });
    s.step("complete", |t| {
        t.root(|ctx, root| {
            ctx.data_mut(root)?.set_status(Status::Completed);
            Ok(())
        });
    });
    s.step("change after close", |t| {
        t.try_update::<Sub1>(&["SubComponent1"], Intent::Observe, |ctx, this| {
            ctx.data_mut(this)?.run_id = "closed".into();
            Ok(())
        })
        .unwrap();
        t.try_update::<Root>(&[], Intent::Observe, |ctx, root| {
            ctx.data_mut(root)?.run_id = "closed".into();
            Ok(())
        })
        .unwrap();
    });

    for passive in [false, true] {
        let (name, tree) = match &s.passive {
            Some(execution) if passive => ("passive snapshot", &execution.tree),
            _ => ("snapshot", &s.active.tree),
        };
        let mut lines: Vec<_> = node_lines(&tree.snapshot(None)).collect();
        sort(&mut lines);
        s.record(name, false, lines);
    }

    s.active = Execution::create(skip, s.now + TimeDelta::seconds(1));
    s.passive = None;
    s.step("create another", |_| {});
    s.step("terminate", |t| {
        let request = TerminateRequest {
            reason: "reason".into(),
            ..Default::default()
        };
        t.tree.terminate(&mut t.backend, &request, "test").unwrap();
    });
    s.steps
}

#[test]
#[ignore = "needs the Go tree fixture from evals/chasm"]
fn go_transactions() {
    let mut rust = Vec::new();
    for skip in [false, true] {
        for clean in [Clean::Never, Clean::Skip, Clean::Verify] {
            rust.extend(scenario(skip, clean));
        }
    }
    compare(&rust, ".live-tree");
}

/// Compares steps with those that a Go test recorded.
pub(crate) fn compare(rust: &[Step], fixture: &str) {
    let path = std::env::var("CHASM_IDS").unwrap() + fixture;
    let go = parse(&std::fs::read_to_string(path).unwrap());
    let mut different = Vec::new();
    for (rust, go) in rust.iter().zip(&go) {
        assert_eq!(rust.name, go.name);
        if rust != go {
            let only = |a: &Step, b: &Step| -> Vec<_> {
                let lines = a.lines.iter().filter(|line| !b.lines.contains(line));
                lines.cloned().collect()
            };
            different.push(format!(
                "{}: clean in Rust: {}, in Go: {}\nonly in Rust: {:#?}\nonly in Go: {:#?}",
                rust.name,
                rust.clean,
                go.clean,
                only(rust, go),
                only(go, rust)
            ));
        }
    }
    assert_eq!(rust.len(), go.len());
    assert!(
        different.is_empty(),
        "{} of {} steps differ\n{}",
        different.len(),
        go.len(),
        different.join("\n")
    );
}

fn updated(lines: &[Line]) -> Vec<&str> {
    let paths = lines.iter().filter_map(|line| match line {
        Line::Node(path, _) => Some(path.as_str()),
        _ => None,
    });
    paths.collect()
}

#[test]
fn settings_decide_whether_unchanged_nodes_are_written() {
    let lines = |skip, clean, name: &str| {
        let steps = scenario(skip, clean);
        let step = steps.into_iter().find(|step| step.name.ends_with(name));
        let step = step.unwrap();
        (step.clean, step.lines)
    };
    let (clean, written) = lines(false, Clean::Never, "/read child");
    assert!(!clean);
    assert_eq!(updated(&written), ["", "SubComponent1"]);
    let (clean, written) = lines(true, Clean::Never, "/read child");
    assert!(!clean);
    assert!(updated(&written).is_empty());
    for mode in [Clean::Skip, Clean::Verify] {
        let (clean, written) = lines(false, mode, "/read child");
        assert!(clean);
        assert!(updated(&written).is_empty());
    }
}

#[test]
fn pointers_must_lead_to_ancestors() {
    let mut execution = Execution::create(false, base());
    execution.root(|ctx, root| {
        let child = ctx.component(root, SUB_COMPONENT1)?.unwrap();
        let grandchild = ctx.component(child, SUB_COMPONENT11)?.unwrap();
        ctx.point_to_component(root, SIBLING_POINTER, grandchild)
    });
    let error = execution.try_close().unwrap_err();
    assert!(error.to_string().contains("not an ancestor"), "{error}");

    let mut execution = Execution::create(false, base());
    execution.sub11(|ctx, this| {
        let parent = ctx.parent(this)?.unwrap();
        ctx.point_to_component(this, PARENT_POINTER, parent)
    });
    let (mutation, _) = execution.close();
    assert!(
        mutation
            .updated
            .contains_key("SubComponent1$SubComponent11$ParentComponentPtr")
    );
}

#[test]
fn handles_of_removed_components_are_invalid() {
    let mut execution = Execution::create(false, base());
    execution.sub1(|ctx, this| {
        let old = ctx.component(this, SUB_COMPONENT11)?.unwrap();
        let new = ctx.set_component(this, SUB_COMPONENT11, named("new"))?;
        assert!(ctx.data(old).is_err());
        assert_eq!(ctx.data(new)?.create_request_id, "new");
        ctx.remove_component(this, SUB_COMPONENT11)?;
        assert!(ctx.data(new).is_err());
        assert!(ctx.component(this, SUB_COMPONENT11)?.is_none());
        Ok(())
    });
}

#[test]
fn undeclared_fields_are_refused() {
    let mut execution = Execution::create(false, base());
    let result = execution.try_update::<Sub1>(&["SubComponent1"], Intent::Progress, |ctx, this| {
        ctx.set_data(this, DataField::<Data>::new("Unknown"), Data::default())
    });
    assert!(result.is_err());
}

#[test]
fn closed_ancestors_refuse_progress() {
    let mut execution = Execution::create(false, base());
    execution.close();
    execution.root(|ctx, root| {
        ctx.data_mut(root)?.set_status(Status::Completed);
        Ok(())
    });
    execution.close();
    let path = ["SubComponent1"];
    let mut update =
        |intent| execution.try_update::<Sub1>(&path, intent, |ctx, this| append(ctx, this, "x"));
    assert!(update(Intent::Progress).is_err());
    assert!(update(Intent::Observe).is_ok());
    // Visibility is detached.
    execution
        .try_update::<Visibility>(&["Visibility"], Intent::Progress, |_, _| Ok(()))
        .unwrap();
}

#[test]
fn side_effect_tasks_are_checked_against_the_tree() {
    let mut execution = Execution::create(false, base());
    let (_, lines) = execution.close();
    let info = lines
        .iter()
        .find_map(|line| match line {
            Line::SideEffect { category, info, .. } if category == "transfer" => Some(info.clone()),
            _ => None,
        })
        .unwrap();
    let check = |execution: &Execution, info: &ChasmTaskInfo| {
        execution
            .tree
            .check_side_effect_task(&execution.backend, info, &TaskInvocation::default())
            .unwrap()
    };
    assert_eq!(check(&execution, &info), SideEffectTaskState::Valid);
    let mut other = info.clone();
    other.task_versioned_transition_offset += 100;
    assert_eq!(check(&execution, &other), SideEffectTaskState::NotInTree);
    other = info.clone();
    other.path = vec!["missing".into()];
    assert_eq!(check(&execution, &other), SideEffectTaskState::NotInTree);

    execution.root(|ctx, root| {
        ctx.data_mut(root)?.run_id = "[a]".into();
        Ok(())
    });
    assert_eq!(check(&execution, &info), SideEffectTaskState::Invalid);
    execution.close();
    assert_eq!(check(&execution, &info), SideEffectTaskState::NotInTree);
}

#[test]
fn snapshots_replace_the_tree() {
    let mut source = Execution::create(false, base());
    source.close();
    let nodes = source.tree.snapshot(None);
    let mut target = Execution {
        tree: Tree::load(registry(), &source.backend, nodes.clone()).unwrap(),
        backend: Backend::new(false),
        active: false,
    };
    source.sub1(|ctx, this| {
        ctx.remove_component(this, SUB_COMPONENT11)?;
        ctx.set_component(this, SUB_COMPONENT11_2, named("new"))
            .map(|_| ())
    });
    source.close();
    let nodes = source.tree.snapshot(None);
    target
        .tree
        .apply_snapshot(&source.backend, nodes.clone())
        .unwrap();
    let (mutation, _) = target.close();
    assert_eq!(
        mutation.deleted.iter().collect::<Vec<_>>(),
        ["SubComponent1$SubComponent11"]
    );
    assert!(target.tree.snapshot(None).keys().eq(nodes.keys()));
}
