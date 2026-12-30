//! Tasks on their way from history or a backlog to a poller. Port of `task.go`.

use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use prost_types::Timestamp;
use temporal_common::metrics::Tag;
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersion;
use temporal_proto::temporal::server::api::enums::v1::TaskSource;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DispatchNexusTaskRequest, DispatchNexusTaskResponse, QueryWorkflowRequest,
    QueryWorkflowResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskInfo};
use temporal_proto::temporal::server::api::taskqueue::v1::slot_owner::{Owner, WorkflowEventOwner};
use temporal_proto::temporal::server::api::taskqueue::v1::{
    BuildIdRedirectInfo, LimiterHint, SlotOwner, TaskForwardInfo,
};
use tokio::sync::oneshot;

use crate::call::{CallContext, canceled};
use crate::error::{Error, Result};
use crate::fair_level::FairLevel;
use crate::fc::Tx;
use crate::fc::client::strip_component_ref_namespace;
use crate::lock;
use crate::matcher_data::{MatcherData, TaskKey};

/// Effective priorities are priority keys times this, to leave room between the levels.
pub const EFFECTIVE_PRIORITY_FACTOR: i32 = 10;

/// The task ID of tasks that are not from a backlog.
const SYNC_MATCH_TASK_ID: i64 = -137;

/// Why a task was dropped instead of dispatched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    NotFound,
    InternalError,
    DataLoss,
    ExpiredRead,
    ExpiredMemory,
    StickyWorkerUnavailable,
    Invalid,
    /// History moved the workflow away from a worker that is gone and rescheduled its tasks.
    SessionWorkerQueueDraining,
    FlowControlCommitFailed,
}

impl DropReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::InternalError => "internal_error",
            Self::DataLoss => "data_loss",
            Self::ExpiredRead => "expired_read",
            Self::ExpiredMemory => "expired_memory",
            Self::StickyWorkerUnavailable => "sticky_worker_unavailable",
            Self::Invalid => "invalid",
            Self::SessionWorkerQueueDraining => "session_worker_queue_draining",
            Self::FlowControlCommitFailed => "fc_commit",
        }
    }

    /// The tag of the `tasks_dropped` metric.
    pub fn tag(self) -> Tag {
        Tag::new("reason", self.as_str())
    }
}

/// Makes who has the task decide again which queue it belongs to.
pub fn reprocess_error() -> Error {
    Error::cancelled("reprocess task")
}

/// What became of a task.
#[derive(Debug, Clone)]
pub struct TaskResponse {
    pub outcome: TaskOutcome,
    /// For the partition that forwarded the task, if one did.
    pub hints: Vec<LimiterHint>,
}

#[derive(Debug, Clone)]
pub enum TaskOutcome {
    /// Matched with a local poller. An error means that the task could not be started.
    Started(Result<()>),
    Dropped(DropReason),
    /// Sent to another partition.
    Forwarded(Result<ForwardReply>),
    /// Taken out of the matcher before it was matched, to be directed again.
    Reprocess,
}

impl TaskOutcome {
    pub fn error(&self) -> Option<Error> {
        match self {
            Self::Started(result) => result.as_ref().err().cloned(),
            Self::Forwarded(result) => result.as_ref().err().cloned(),
            Self::Dropped(_) => None,
            Self::Reprocess => Some(reprocess_error()),
        }
    }
}

/// The result of a forwarded task.
#[derive(Debug, Clone, PartialEq)]
pub enum ForwardReply {
    /// Workflow and activity tasks have none.
    None,
    Query(Box<QueryWorkflowResponse>),
    Nexus(Box<DispatchNexusTaskResponse>),
}

#[derive(Debug)]
pub enum Payload {
    /// An activity or workflow task.
    Event {
        info: Arc<AllocatedTaskInfo>,
        forward_info: Option<TaskForwardInfo>,
    },
    Query(Box<QueryTask>),
    Nexus(Box<NexusTask>),
}

#[derive(Debug)]
pub struct QueryTask {
    pub id: String,
    pub create_time: Timestamp,
    pub request: QueryWorkflowRequest,
}

#[derive(Debug)]
pub struct NexusTask {
    pub id: String,
    pub create_time: Timestamp,
    pub deadline: tokio::time::Instant,
    pub operation_timeout: Option<(tokio::time::Instant, temporal_common::go::Duration)>,
    pub request: DispatchNexusTaskRequest,
}

type OnFinished = Box<dyn FnOnce(&Task, TaskResponse) + Send>;
type OnSuccess = Box<dyn FnOnce(&Task) + Send>;

/// Gets the response of a task exactly once.
enum Finisher {
    /// Somebody waits for the task.
    Reply(oneshot::Sender<TaskResponse>),
    /// The backlog that the task comes from.
    Backlog(OnFinished),
}

#[derive(Default)]
enum Placement {
    #[default]
    New,
    Queued(Weak<MatcherData>, TaskKey),
    Evicted,
}

/// Where a task is, for its backlog to take it back. A backlog that adds a task again does so with
/// a new [`Task`] in the same slot.
#[derive(Default)]
pub(crate) struct Slot(Mutex<Placement>);

impl Slot {
    /// Takes the task out of the matcher, if it is there, and keeps it from being added later.
    pub(crate) fn evict(&self) {
        let placement = std::mem::replace(&mut *lock(&self.0), Placement::Evicted);
        if let Placement::Queued(matcher, key) = placement
            && let Some(matcher) = matcher.upgrade()
        {
            matcher.remove_task(&key);
        }
    }
}

/// A task that is neither started nor finished.
pub struct Task {
    pub payload: Payload,
    pub source: TaskSource,
    /// Set if a redirect rule was applied.
    pub redirect_info: Option<BuildIdRedirectInfo>,
    /// Whether the task goes to another queue than the one whose backlog it was read from.
    pub redirected_from_backlog: bool,
    /// The priority key times [`EFFECTIVE_PRIORITY_FACTOR`], possibly adjusted. Lower goes first.
    pub effective_priority: i32,
    /// The larger of the revision numbers of the task directive and of the routing config.
    pub dispatch_revision: i64,
    pub target_version: Option<WorkerDeploymentVersion>,
    is_sync: bool,
    finisher: Mutex<Option<Finisher>>,
    slot: Arc<Slot>,
}

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Task")
            .field("payload", &self.payload)
            .field("source", &self.source)
            .field("effective_priority", &self.effective_priority)
            .finish_non_exhaustive()
    }
}

impl Task {
    fn new(payload: Payload, source: TaskSource, finisher: Finisher) -> Self {
        let mut task = Self {
            payload,
            source,
            redirect_info: None,
            redirected_from_backlog: false,
            effective_priority: 0,
            dispatch_revision: 0,
            target_version: None,
            is_sync: matches!(finisher, Finisher::Reply(_)),
            finisher: Mutex::new(Some(finisher)),
            slot: Arc::default(),
        };
        let key = task.priority().map_or(0, |priority| priority.priority_key);
        task.effective_priority = EFFECTIVE_PRIORITY_FACTOR.wrapping_mul(key);
        task
    }

    fn with_reply(payload: Payload, source: TaskSource) -> (Self, oneshot::Receiver<TaskResponse>) {
        let (sender, receiver) = oneshot::channel();
        (
            Self::new(payload, source, Finisher::Reply(sender)),
            receiver,
        )
    }

    /// A workflow or activity task that history or another partition offers.
    pub fn for_sync_match(
        info: TaskInfo,
        forward_info: Option<TaskForwardInfo>,
    ) -> (Self, oneshot::Receiver<TaskResponse>) {
        let source = forward_info
            .as_ref()
            .map_or(TaskSource::History, TaskForwardInfo::task_source);
        let redirect_info = forward_info.as_ref().and_then(|f| f.redirect_info.clone());
        let info = Arc::new(AllocatedTaskInfo {
            data: Some(info),
            task_id: SYNC_MATCH_TASK_ID,
            ..Default::default()
        });
        let (mut task, reply) = Self::with_reply(Payload::Event { info, forward_info }, source);
        task.redirect_info = redirect_info;
        (task, reply)
    }

    /// Calls `on_finished` once the task is matched and started, or cannot be. It is not called
    /// if the task is evicted.
    pub fn from_backlog(
        info: Arc<AllocatedTaskInfo>,
        on_finished: impl FnOnce(&Self, TaskResponse) + Send + 'static,
    ) -> Self {
        let payload = Payload::Event {
            info,
            forward_info: None,
        };
        let finisher = Finisher::Backlog(Box::new(on_finished));
        Self::new(payload, TaskSource::DbBacklog, finisher)
    }

    #[cfg(test)]
    pub(crate) fn evict(&self) {
        self.slot.evict();
    }

    #[cfg(test)]
    pub(crate) fn is_evicted(&self) -> bool {
        matches!(*lock(&self.slot.0), Placement::Evicted)
    }

    pub fn query(
        id: String,
        request: QueryWorkflowRequest,
        now: Timestamp,
    ) -> (Self, oneshot::Receiver<TaskResponse>) {
        let create_time = original_create_time(request.forward_info.as_ref()).unwrap_or(now);
        let query = QueryTask {
            id,
            create_time,
            request,
        };
        Self::with_reply(Payload::Query(Box::new(query)), TaskSource::History)
    }

    pub fn nexus(
        id: String,
        request: DispatchNexusTaskRequest,
        deadline: tokio::time::Instant,
        operation_timeout: Option<(tokio::time::Instant, temporal_common::go::Duration)>,
        now: Timestamp,
    ) -> (Self, oneshot::Receiver<TaskResponse>) {
        let create_time = original_create_time(request.forward_info.as_ref()).unwrap_or(now);
        let nexus = NexusTask {
            id,
            create_time,
            deadline,
            operation_timeout,
            request,
        };
        Self::with_reply(Payload::Nexus(Box::new(nexus)), TaskSource::History)
    }

    /// The stored form of a workflow or activity task.
    pub fn event(&self) -> Option<&Arc<AllocatedTaskInfo>> {
        match &self.payload {
            Payload::Event { info, .. } => Some(info),
            _ => None,
        }
    }

    pub fn event_data(&self) -> Option<&TaskInfo> {
        self.event()?.data.as_ref()
    }

    pub fn is_query(&self) -> bool {
        matches!(self.payload, Payload::Query(_))
    }

    /// Whether somebody waits for the task, as opposed to tasks from a local backlog.
    pub fn is_sync_match(&self) -> bool {
        self.is_sync
    }

    /// Set if another partition forwarded the task.
    pub fn forward_info(&self) -> Option<&TaskForwardInfo> {
        match &self.payload {
            Payload::Event { forward_info, .. } => forward_info.as_ref(),
            Payload::Query(query) => query.request.forward_info.as_ref(),
            Payload::Nexus(nexus) => nexus.request.forward_info.as_ref(),
        }
    }

    pub fn is_forwarded(&self) -> bool {
        self.forward_info().is_some()
    }

    /// Whether the task is part of a backlog of this partition.
    pub fn is_local_backlog(&self) -> bool {
        self.source == TaskSource::DbBacklog && !self.is_forwarded()
    }

    /// When the first partition got the task.
    pub fn create_time(&self) -> Option<Timestamp> {
        original_create_time(self.forward_info()).or_else(|| match &self.payload {
            Payload::Event { .. } => self.event_data()?.create_time,
            Payload::Query(query) => Some(query.create_time),
            Payload::Nexus(nexus) => Some(nexus.create_time),
        })
    }

    pub fn priority(&self) -> Option<&Priority> {
        match &self.payload {
            Payload::Event { .. } => self.event_data()?.priority.as_ref(),
            Payload::Query(query) => query.request.priority.as_ref(),
            Payload::Nexus(_) => None,
        }
    }

    pub(crate) fn fair_level(&self) -> FairLevel {
        self.event()
            .map_or_else(FairLevel::default, |info| FairLevel::of_task(info))
    }

    /// Who holds the concurrency slots of the task: the component that a CHASM task belongs to,
    /// or else the scheduled event. `None` if nobody could interpret the IDs.
    pub fn slot_owner(&self, queue_type: TaskQueueType) -> Option<SlotOwner> {
        let data = self.event_data()?;
        let owner = if !data.component_ref.is_empty() {
            let stripped = strip_component_ref_namespace(&data.component_ref).ok()?;
            Owner::ComponentRef(stripped.into())
        } else if matches!(
            queue_type,
            TaskQueueType::Activity | TaskQueueType::Workflow
        ) {
            Owner::WorkflowEvent(WorkflowEventOwner {
                workflow_id: data.workflow_id.clone(),
                run_id: data.run_id.clone(),
                scheduled_event_id: data.scheduled_event_id,
            })
        } else {
            return None;
        };
        Some(SlotOwner { owner: Some(owner) })
    }

    /// Adds the task to a matcher with `add`, unless it is evicted.
    pub(crate) fn place(
        &self,
        matcher: &Weak<MatcherData>,
        add: impl FnOnce() -> Result<TaskKey>,
    ) -> Result<bool> {
        // `Slot::evict` waits for this lock, so it finds the task wherever `add` puts it.
        let mut placement = lock(&self.slot.0);
        if matches!(*placement, Placement::Evicted) {
            return Ok(false);
        }
        *placement = Placement::Queued(matcher.clone(), add()?);
        Ok(true)
    }

    pub(crate) fn in_slot(mut self, slot: Arc<Slot>) -> Self {
        self.slot = slot;
        self
    }

    /// Reports what became of the task. Only the first call has an effect.
    fn respond(&self, outcome: TaskOutcome, hints: Vec<LimiterHint>) {
        let finisher = lock(&self.finisher).take();
        let response = TaskResponse { outcome, hints };
        match finisher {
            // Who waited may have given up.
            Some(Finisher::Reply(reply)) => drop(reply.send(response)),
            Some(Finisher::Backlog(on_finished)) => on_finished(self, response),
            None => {}
        }
    }

    /// For a task that was taken out of a matcher to be directed again.
    pub fn reprocess(&self) {
        self.respond(TaskOutcome::Reprocess, Vec::new());
    }

    /// For a task from a backlog that is stored in the backlog of another queue now.
    pub fn moved(&self) {
        self.respond(TaskOutcome::Started(Ok(())), Vec::new());
    }
}

fn original_create_time(forward_info: Option<&TaskForwardInfo>) -> Option<Timestamp> {
    forward_info?.create_time
}

/// A task that a poller got, which has to be finished. Dropping it reports that the poll was
/// canceled, so that the task is not lost.
pub struct MatchedTask {
    task: Arc<Task>,
    tx: Option<Tx>,
    call: Option<CallContext>,
    on_success: Option<OnSuccess>,
    is_finished: bool,
}

impl fmt::Debug for MatchedTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("MatchedTask").field(&self.task).finish()
    }
}

impl MatchedTask {
    pub(crate) fn new(task: Arc<Task>, tx: Option<Tx>, call: Option<CallContext>) -> Self {
        Self {
            task,
            tx,
            call,
            on_success: None,
            is_finished: false,
        }
    }

    pub fn task(&self) -> &Arc<Task> {
        &self.task
    }

    /// The flow control transaction, which is checked. `None` if the task has no limiters.
    pub fn tx(&mut self) -> Option<&mut Tx> {
        self.tx.as_mut()
    }

    /// The request that offered the task, if there is one.
    pub fn call(&self) -> Option<&CallContext> {
        self.call.as_ref()
    }

    /// Sets what to call if the task is dispatched.
    pub fn on_success(&mut self, f: impl FnOnce(&Task) + Send + 'static) {
        self.on_success = Some(Box::new(f));
    }

    fn end(&mut self, outcome: TaskOutcome, return_tokens: bool) {
        self.is_finished = true;
        let mut hints = Vec::new();
        if let Some(mut tx) = self.tx.take() {
            if return_tokens {
                tx.rollback();
            } else {
                tx.close();
            }
            hints = tx.hints().to_vec();
        }
        self.task.respond(outcome, hints);
    }

    /// Reports whether the task was started. An error returns the tokens of limiters.
    pub fn finish(mut self, result: Result<()>) {
        if result.is_ok()
            && let Some(on_success) = self.on_success.take()
        {
            on_success(&self.task);
        }
        let failed = result.is_err();
        self.end(TaskOutcome::Started(result), failed);
    }

    /// Reports that the task is not needed any more.
    pub fn discard(mut self, reason: DropReason) {
        self.end(TaskOutcome::Dropped(reason), true);
    }

    /// Reports the result of forwarding the task. `hints` are what the other partition knows about
    /// the limiters.
    pub fn finish_forward(mut self, result: Result<ForwardReply>, hints: &[LimiterHint]) {
        if let Some(tx) = &self.tx {
            // Before returning tokens, which must not be added on top of the state in the hints.
            tx.apply_hints(hints);
        }
        // The error of a query or Nexus task is its result. It does not mean that it was not
        // dispatched.
        let not_dispatched = result.is_err() && matches!(self.task.payload, Payload::Event { .. });
        self.end(TaskOutcome::Forwarded(result), not_dispatched);
    }
}

impl Drop for MatchedTask {
    fn drop(&mut self) {
        if !self.is_finished {
            // The handler of a poll is dropped when its caller goes away, maybe during the call to
            // history. An internal error would make the request that added the task run again here.
            self.end(TaskOutcome::Started(Err(canceled())), true);
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use prost::bytes::Bytes;
    use temporal_common::clock::EventTimeSource;
    use temporal_proto::temporal::server::api::persistence::v1::{
        ChasmComponentRef, VersionedTransition,
    };

    use super::*;
    use crate::fc::client::restore_component_ref_namespace;
    use crate::fc::{FlowControlled, Limiter, LimiterConfig, Readiness, local_only};
    use crate::limiter::Params;

    /// A task with one limiter that admits one task.
    struct Limited([Limiter; 1]);

    impl FlowControlled for Limited {
        fn limiters(&self) -> &[Limiter] {
            &self.0
        }
        fn priority_and_age(&self) -> (i32, i64) {
            (0, 0)
        }
        fn slot_owner(&self) -> Option<SlotOwner> {
            None
        }
    }

    struct Token(Arc<Readiness>);

    impl Token {
        fn tx(&self) -> Tx {
            let limiter = Limiter {
                key: "limiter".into(),
                config: LimiterConfig::LocalRate(Params {
                    interval: 1_000_000_000,
                    burst: 0,
                }),
                config_version: 0,
            };
            self.0
                .new_tx(&"namespace".into(), &Limited([limiter]), None)
                .expect("there is a limiter")
        }

        fn is_available(&self) -> bool {
            let mut tx = self.tx();
            let result = tx.check().is_ok();
            tx.rollback();
            result
        }
    }

    fn matched(task: Task) -> (MatchedTask, Token) {
        let time = EventTimeSource::new();
        time.advance(temporal_common::go::Duration::HOUR);
        let token = Token(local_only(Arc::new(time)));
        let mut tx = token.tx();
        tx.check().unwrap();
        (MatchedTask::new(Arc::new(task), Some(tx), None), token)
    }

    fn outcome(mut reply: oneshot::Receiver<TaskResponse>) -> TaskOutcome {
        reply.try_recv().expect("there is a response").outcome
    }

    #[tokio::test]
    async fn finishing_reports_and_keeps_or_returns_the_token() {
        let new = || Task::for_sync_match(TaskInfo::default(), None);

        let (task, reply) = new();
        let (task, token) = matched(task);
        task.finish(Ok(()));
        assert!(matches!(outcome(reply), TaskOutcome::Started(Ok(()))));
        assert!(!token.is_available());

        let (task, reply) = new();
        let (task, token) = matched(task);
        task.finish(Err(Error::internal("start failed")));
        assert_eq!(outcome(reply).error().unwrap().message(), "start failed");
        assert!(token.is_available());

        let (task, reply) = new();
        let (task, token) = matched(task);
        task.discard(DropReason::Invalid);
        let got = outcome(reply);
        assert!(matches!(got, TaskOutcome::Dropped(DropReason::Invalid)));
        assert!(token.is_available());

        let (task, reply) = new();
        let (task, token) = matched(task);
        task.finish_forward(Ok(ForwardReply::None), &[]);
        let got = outcome(reply);
        assert!(matches!(
            got,
            TaskOutcome::Forwarded(Ok(ForwardReply::None))
        ));
        assert!(!token.is_available());

        let (task, reply) = new();
        let (task, token) = matched(task);
        task.finish_forward(Err(Error::internal("forward failed")), &[]);
        let got = outcome(reply);
        assert!(matches!(got, TaskOutcome::Forwarded(Err(_))));
        assert!(token.is_available());

        let (task, reply) = new();
        let (task, token) = matched(task);
        drop(task);
        assert_eq!(outcome(reply).error(), Some(canceled()));
        assert!(token.is_available());
    }

    #[tokio::test]
    async fn errors_of_forwarded_queries_and_nexus_tasks_keep_the_token() {
        let now = Timestamp::default();
        let query = Task::query(String::new(), QueryWorkflowRequest::default(), now).0;
        let deadline = tokio::time::Instant::now();
        let request = DispatchNexusTaskRequest::default();
        let nexus = Task::nexus(String::new(), request, deadline, None, now).0;
        for task in [query, nexus] {
            let (task, token) = matched(task);
            task.finish_forward(Err(Error::internal("query failed")), &[]);
            assert!(!token.is_available());
        }
    }

    #[test]
    fn only_success_is_recorded() {
        for (result, want) in [(Ok(()), 1), (Err(Error::internal("failed")), 0)] {
            let recorded = Arc::new(Mutex::new(0));
            let task = Task::for_sync_match(TaskInfo::default(), None).0;
            let mut task = MatchedTask::new(Arc::new(task), None, None);
            let count = recorded.clone();
            task.on_success(move |_| *lock(&count) += 1);
            task.finish(result);
            assert_eq!(*lock(&recorded), want);
        }
    }

    fn backlog(data: TaskInfo) -> Task {
        let info = AllocatedTaskInfo {
            data: Some(data),
            ..Default::default()
        };
        Task::from_backlog(Arc::new(info), |_, _| {})
    }

    #[test]
    fn slot_owners() {
        let task = backlog(TaskInfo {
            workflow_id: "wf".to_owned(),
            run_id: "run".to_owned(),
            scheduled_event_id: 7,
            ..Default::default()
        });
        for queue_type in [TaskQueueType::Activity, TaskQueueType::Workflow] {
            let want = Owner::WorkflowEvent(WorkflowEventOwner {
                workflow_id: "wf".to_owned(),
                run_id: "run".to_owned(),
                scheduled_event_id: 7,
            });
            assert_eq!(task.slot_owner(queue_type).unwrap().owner, Some(want));
        }
        for queue_type in [TaskQueueType::Unspecified, TaskQueueType::Nexus] {
            assert_eq!(task.slot_owner(queue_type), None);
        }

        let component = ChasmComponentRef {
            namespace_id: "ns".to_owned(),
            business_id: "activity-id".to_owned(),
            run_id: "activity-run".to_owned(),
            archetype_id: 5,
            execution_versioned_transition: Some(VersionedTransition {
                namespace_failover_version: 1,
                transition_count: 3,
            }),
            ..Default::default()
        };
        let task = backlog(TaskInfo {
            component_ref: component.encode_to_vec().into(),
            ..Default::default()
        });
        let owner = task.slot_owner(TaskQueueType::Nexus).unwrap().owner;
        let Some(Owner::ComponentRef(stripped)) = owner else {
            panic!("unexpected owner: {owner:?}");
        };
        let restored = restore_component_ref_namespace(&stripped, "ns").unwrap();
        assert_eq!(ChasmComponentRef::decode(&restored[..]).unwrap(), component);
        let stripped = ChasmComponentRef::decode(&stripped[..]).unwrap();
        assert_eq!(stripped.namespace_id, "");

        let malformed = backlog(TaskInfo {
            component_ref: Bytes::from_static(&[0xff]),
            ..Default::default()
        });
        assert_eq!(malformed.slot_owner(TaskQueueType::Activity), None);
    }

    #[test]
    fn forwarded_tasks_keep_source_and_create_time() {
        let created = Timestamp {
            seconds: 5,
            nanos: 0,
        };
        let forward_info = TaskForwardInfo {
            task_source: TaskSource::DbBacklog.into(),
            create_time: Some(created),
            ..Default::default()
        };
        let (task, _) = Task::for_sync_match(TaskInfo::default(), Some(forward_info.clone()));
        assert_eq!(task.source, TaskSource::DbBacklog);
        assert!(!task.is_local_backlog());
        assert_eq!(task.create_time(), Some(created));

        let request = QueryWorkflowRequest {
            forward_info: Some(forward_info),
            ..Default::default()
        };
        let (query, _) = Task::query("id".to_owned(), request, Timestamp::default());
        assert_eq!(query.source, TaskSource::History);
        assert_eq!(query.create_time(), Some(created));
    }
}
