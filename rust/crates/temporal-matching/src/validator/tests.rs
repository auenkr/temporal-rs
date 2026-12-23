//! Ported from `task_validation_test.go`.

use std::sync::Mutex;

use prost_types::Timestamp;
use temporal_common::clock::EventTimeSource;
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::{Collection, MemoryClient, Property, keys};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};

use super::*;
use crate::clock::NANOS_PER_SECOND;
use crate::error::Error;
use crate::lock;

const WORKFLOW: TaskQueueType = TaskQueueType::Workflow;
const ACTIVITY: TaskQueueType = TaskQueueType::Activity;

/// Knows the namespaces `active` and `passive`, which are active in the clusters of these names.
struct Namespaces;

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord> {
        let (Lookup::Id(id) | Lookup::Name(id)) = lookup;
        if !["active", "passive"].contains(&id) {
            return Err(Error::namespace_not_found(id));
        }
        Ok(NamespaceRecord {
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: id.to_owned(),
                    name: id.to_owned(),
                    ..Default::default()
                }),
                config: Some(NamespaceConfig::default()),
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: id.to_owned(),
                    clusters: vec!["active".to_owned(), "passive".to_owned()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            is_global: true,
            notification_version: 1,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage> {
        panic!("not started")
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Request {
    Workflow(IsWorkflowTaskValidRequest),
    Activity(IsActivityTaskValidRequest),
}

struct History {
    response: Result<bool>,
    requests: Mutex<Vec<Request>>,
}

impl History {
    fn respond(&self, request: Request, deadline: Option<Instant>) -> Result<bool> {
        assert!(deadline.unwrap() <= Instant::now() + CALL_TIMEOUT);
        lock(&self.requests).push(request);
        self.response.clone()
    }
}

#[async_trait]
impl HistoryClient for History {
    async fn is_workflow_task_valid(
        &self,
        request: IsWorkflowTaskValidRequest,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        self.respond(Request::Workflow(request), deadline)
    }

    async fn is_activity_task_valid(
        &self,
        request: IsActivityTaskValidRequest,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        self.respond(Request::Activity(request), deadline)
    }
}

struct Fixture {
    validator: HistoryValidator,
    history: Arc<History>,
    settings: Arc<MemoryClient>,
}

impl Fixture {
    fn new(response: Result<bool>) -> Self {
        let settings = MemoryClient::new();
        let config = QueueConfig::for_test_with(&Collection::new(settings.clone()), WORKFLOW);
        let namespaces = Registry::new(
            Arc::new(Namespaces),
            "active",
            Property::fixed(Duration::SECOND),
            Property::fixed(false),
            &Handler::noop(),
        );
        let history = Arc::new(History {
            response,
            requests: Mutex::default(),
        });
        let time = Arc::new(EventTimeSource::new());
        time.advance(Duration::HOUR * 1000);
        let validator = HistoryValidator::new(config, "active", namespaces, history.clone(), time);
        Self {
            validator,
            history,
            settings,
        }
    }

    fn now(&self) -> i64 {
        unix_nanos(&*self.validator.time)
    }

    fn threshold(&self) -> Duration {
        self.validator.config.validator_validation_threshold()
    }

    fn ago(&self, age: Duration) -> Timestamp {
        let nanos = self.now() - age.as_nanos();
        Timestamp {
            seconds: nanos.div_euclid(NANOS_PER_SECOND),
            nanos: nanos.rem_euclid(NANOS_PER_SECOND) as i32,
        }
    }

    fn task(&self, namespace_id: &str, age: Option<Duration>) -> Arc<AllocatedTaskInfo> {
        Arc::new(AllocatedTaskInfo {
            data: Some(TaskInfo {
                namespace_id: namespace_id.to_owned(),
                create_time: age.map(|age| self.ago(age)),
                ..Default::default()
            }),
            task_id: 42,
            ..Default::default()
        })
    }

    /// How long ago the task was known to be valid.
    fn cached_age(&self, task: &Arc<AllocatedTaskInfo>) -> Option<Duration> {
        let validated = self.validator.validated.get(&ByAddress(task.clone()));
        validated.map(|validated| Duration(self.now() - validated))
    }

    fn set_validated(&self, task: &Arc<AllocatedTaskInfo>, age: Duration) {
        let key = ByAddress(task.clone());
        self.validator
            .validated
            .put(key, self.now() - age.as_nanos());
    }

    fn requests(&self) -> Vec<Request> {
        std::mem::take(&mut lock(&self.history.requests))
    }
}

#[test]
fn new_tasks() {
    let f = Fixture::new(Ok(true));
    let half = f.threshold() / 2;
    let double = f.threshold() * 2;
    for (is_active, age, want) in [
        (true, Some(double), false),
        (true, None, false),
        (false, Some(half), false),
        (false, Some(double), true),
        (false, None, false),
    ] {
        let task = f.task("nsid", age);
        assert_eq!(f.validator.is_due(&task, is_active), want);
        assert_eq!(f.cached_age(&task), Some(age.unwrap_or(Duration::ZERO)));
    }
}

#[test]
fn many_threads_see_new_tasks() {
    let f = Fixture::new(Ok(true));
    std::thread::scope(|scope| {
        for _ in 0..20 {
            scope.spawn(|| {
                let task = f.task("nsid", Some(Duration::ZERO));
                assert!(!f.validator.is_due(&task, true));
            });
        }
    });
    assert_eq!(f.validator.validated.size(), 20);
}

#[tokio::test]
async fn what_happens_to_the_cache() {
    for queue_type in [WORKFLOW, ACTIVITY] {
        for (is_expired, response, want, want_cached) in [
            (true, Ok(true), false, None),
            (false, Ok(false), false, None),
            (false, Err(Error::not_found("task not found")), false, None),
            (false, Ok(true), true, Some(Duration::ZERO)),
            (
                false,
                Err(Error::unavailable("history unavailable")),
                true,
                Some(Duration::HOUR),
            ),
        ] {
            let f = Fixture::new(response);
            // The lookup of the namespace fails.
            let mut task = f.task("nsid", Some(Duration::HOUR));
            if is_expired {
                let expiry = Some(f.ago(Duration::HOUR));
                let data = &mut Arc::get_mut(&mut task).unwrap().data;
                data.as_mut().unwrap().expiry_time = expiry;
            }
            f.set_validated(&task, Duration::HOUR);
            assert_eq!(f.validator.maybe_validate(&task, queue_type).await, want);
            assert_eq!(f.cached_age(&task), want_cached);
            let requests = f.requests();
            assert_eq!(requests.len(), usize::from(!is_expired));
            for request in requests {
                let is_activity = matches!(request, Request::Activity(_));
                assert_eq!(is_activity, queue_type == ACTIVITY);
            }
        }
    }
}

#[tokio::test]
async fn first_validation_depends_on_where_the_namespace_is_active() {
    for (namespace, want) in [("active", 0), ("passive", 1), ("unknown", 0)] {
        let f = Fixture::new(Ok(true));
        let task = f.task(namespace, Some(Duration::HOUR));
        assert!(f.validator.maybe_validate(&task, WORKFLOW).await);
        assert_eq!(f.requests().len(), want, "{namespace}");
        // Then the time counts in both cases.
        assert!(f.validator.maybe_validate(&task, WORKFLOW).await);
        assert_eq!(f.requests().len(), 1 - want, "{namespace}");
        assert!(f.validator.maybe_validate(&task, WORKFLOW).await);
        assert_eq!(f.requests().len(), 0, "{namespace}");
    }
}

#[test]
fn tasks_with_the_same_id() {
    for is_active in [true, false] {
        let f = Fixture::new(Ok(true));
        let is_due = |task| f.validator.is_due(task, is_active);
        let [first, second] = [(); 2].map(|()| f.task("nsid", Some(Duration::HOUR)));
        assert_eq!(is_due(&first), !is_active);
        assert_eq!(is_due(&second), !is_active);
        assert_eq!(f.cached_age(&first), Some(Duration::HOUR));
        f.set_validated(&first, Duration::ZERO);
        assert!(!is_due(&first));
        assert!(is_due(&second));
        f.set_validated(&second, Duration::ZERO);
        assert!(!is_due(&second));
    }
}

#[test]
fn known_tasks_are_due_after_an_interval() {
    let f = Fixture::new(Ok(true));
    for is_active in [true, false] {
        for (age, want) in [(f.threshold() / 2, false), (f.threshold() * 2, true)] {
            let task = f.task("nsid", Some(Duration::ZERO));
            f.set_validated(&task, age);
            assert_eq!(f.validator.is_due(&task, is_active), want);
        }
    }
}

#[test]
fn the_interval_can_change() {
    for is_active in [true, false] {
        let f = Fixture::new(Ok(true));
        let task = f.task("nsid", Some(Duration::MINUTE * 5));
        assert!(!f.validator.is_due(&task, is_active));
        assert!(!f.validator.is_due(&task, is_active));
        for (threshold, want) in [
            (Duration::MINUTE, true),
            (Duration::MINUTE * 20, false),
            (Duration::ZERO, true),
        ] {
            let setting = &keys::MATCHING_VALIDATOR_VALIDATION_THRESHOLD;
            let _threshold = f.settings.override_setting(setting, threshold);
            assert_eq!(f.validator.is_due(&task, is_active), want);
        }
    }
}

#[tokio::test]
async fn requests_to_history() {
    let workflow_task = TaskInfo {
        namespace_id: "nsid".to_owned(),
        workflow_id: "workflow".to_owned(),
        run_id: "run".to_owned(),
        scheduled_event_id: 7,
        clock: Some(VectorClock {
            shard_id: 1,
            clock: 2,
            cluster_id: 3,
        }),
        stamp: 9,
        ..Default::default()
    };
    let standalone_activity = TaskInfo {
        workflow_id: String::new(),
        run_id: String::new(),
        scheduled_event_id: 0,
        component_ref: "component".into(),
        ..workflow_task.clone()
    };
    for (task, queue_type) in [
        (&workflow_task, WORKFLOW),
        (&workflow_task, ACTIVITY),
        (&standalone_activity, ACTIVITY),
    ] {
        let namespace_id = task.namespace_id.clone();
        let execution = Some(WorkflowExecution {
            workflow_id: task.workflow_id.clone(),
            run_id: task.run_id.clone(),
        });
        let want = match queue_type {
            WORKFLOW => Request::Workflow(IsWorkflowTaskValidRequest {
                namespace_id,
                execution,
                clock: task.clock,
                scheduled_event_id: task.scheduled_event_id,
                stamp: task.stamp,
            }),
            _ => Request::Activity(IsActivityTaskValidRequest {
                namespace_id,
                execution,
                clock: task.clock,
                scheduled_event_id: task.scheduled_event_id,
                stamp: task.stamp,
                component_ref: task.component_ref.clone(),
            }),
        };
        let unavailable = Err(Error::unavailable("unavailable"));
        for (response, want_result) in [
            (Ok(true), Ok(true)),
            (Err(Error::not_found("task")), Ok(false)),
            (unavailable.clone(), unavailable),
        ] {
            let f = Fixture::new(response);
            assert_eq!(f.validator.is_needed(task, queue_type).await, want_result);
            assert_eq!(f.requests(), std::slice::from_ref(&want));
        }
    }

    // History knows nothing about these.
    let f = Fixture::new(Ok(false));
    let is_needed = f.validator.is_needed(&workflow_task, TaskQueueType::Nexus);
    assert_eq!(is_needed.await, Ok(true));
    assert!(f.requests().is_empty());
}
