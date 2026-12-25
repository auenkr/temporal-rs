//! The activity on the SQLite store.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use temporal_common::{
    headers::{current_caller, scope},
    metrics::{Capture, RecordedValue},
};
use temporal_config::Sql;
use temporal_persistence::{
    PersistenceError, Stored,
    manager::{Call, Calls, Interceptor, RetryPolicy, task::NewTask},
    sql::factory::SqlFactory,
    store::DataStoreFactory,
    types::GetTaskQueueRequest,
};
use temporal_proto::temporal::{
    api::common::v1::WorkflowExecution,
    server::api::persistence::v1::{ExclusiveWorkerAssignment, TaskInfo, TaskQueueInfo},
};
use temporal_workflow::ActivityInfo;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;

/// Counts the calls, and refuses the next ones of an operation.
#[derive(Default)]
struct Faults {
    refuse: Mutex<HashMap<&'static str, usize>>,
    calls: Mutex<HashMap<&'static str, usize>>,
}

impl Faults {
    fn calls(&self, operation: &str) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.get(operation).copied().unwrap_or_default()
    }

    fn refuse(&self, operation: &'static str, times: usize) {
        self.refuse.lock().unwrap().insert(operation, times);
    }
}

impl Interceptor for Faults {
    fn admit(&self, call: &Call<'_>) -> Result<(), PersistenceError> {
        *self
            .calls
            .lock()
            .unwrap()
            .entry(call.operation)
            .or_default() += 1;
        if let Some(left) = self.refuse.lock().unwrap().get_mut(call.operation)
            && *left > 0
        {
            *left -= 1;
            return Err(PersistenceError::Unavailable("refused".into()));
        }
        Ok(())
    }
}

struct Fixture {
    tasks: TaskManager,
    faults: Arc<Faults>,
    metrics: Arc<Capture>,
    namespace_id: String,
}

fn hours_ago(hours: i64) -> Option<prost_types::Timestamp> {
    Some(time::to_proto(time::now() - chrono::Duration::hours(hours)))
}

impl Fixture {
    async fn new() -> Self {
        let config = Sql {
            plugin_name: "sqlite".into(),
            database_name: Uuid::new_v4().to_string(),
            connect_attributes: [("mode".to_owned(), "memory".to_owned())].into(),
            ..Sql::default()
        };
        let factory = SqlFactory::new(&config, "active").await.unwrap();
        let faults = Arc::new(Faults::default());
        let calls = Calls::new(RetryPolicy::NEVER, Some(faults.clone()));
        Self {
            tasks: TaskManager::new(factory.new_task_store().unwrap(), calls),
            faults,
            metrics: Arc::default(),
            namespace_id: Uuid::new_v4().to_string(),
        }
    }

    /// A queue that was updated `idle` hours ago, with one task for each time. Task IDs start at 1.
    async fn queue(&self, name: &str, idle: i64, expiries: &[Option<prost_types::Timestamp>]) {
        self.queue_with(name, idle, expiries, |_| {}).await;
    }

    async fn queue_with(
        &self,
        name: &str,
        idle: i64,
        expiries: &[Option<prost_types::Timestamp>],
        change: impl FnOnce(&mut TaskQueueInfo),
    ) {
        let mut info = TaskQueueInfo {
            namespace_id: self.namespace_id.clone(),
            name: name.to_owned(),
            task_type: 1,
            kind: 1,
            last_update_time: hours_ago(idle),
            ..Default::default()
        };
        change(&mut info);
        let info = Stored::new(info);
        self.tasks.create_task_queue(1, &info).await.unwrap();
        let mut queue = PersistedTaskQueueInfo { range_id: 1, info };
        let tasks: Vec<_> = (1..)
            .zip(expiries)
            .map(|(task_id, &expiry_time)| NewTask {
                task: AllocatedTaskInfo {
                    task_id,
                    data: Some(TaskInfo {
                        namespace_id: self.namespace_id.clone(),
                        expiry_time,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                subqueue: 0,
            })
            .collect();
        for tasks in tasks.chunks(100) {
            let created = self.tasks.create_tasks(&mut queue, tasks, false).await;
            created.unwrap();
        }
    }

    async fn exists(&self, name: &str) -> bool {
        let request = GetTaskQueueRequest {
            namespace_id: self.namespace_id.clone(),
            task_queue: name.to_owned(),
            task_type: 1,
        };
        match self.tasks.get_task_queue(&request).await {
            Ok(_) => true,
            Err(PersistenceError::NotFound(_)) => false,
            Err(error) => panic!("{error}"),
        }
    }

    async fn task_ids(&self, name: &str) -> Vec<i64> {
        let request = GetTasksRequest {
            namespace_id: self.namespace_id.clone(),
            task_queue: name.to_owned(),
            task_type: 1,
            inclusive_min_pass: 0,
            inclusive_min_task_id: 0,
            exclusive_max_task_id: i64::MAX,
            subqueue: 0,
            page_size: 1000,
            use_limit: false,
            next_page_token: Vec::new(),
        };
        let page = self.tasks.get_tasks(&request).await.unwrap();
        page.tasks.iter().map(|task| task.task_id).collect()
    }

    fn scavenger(&self) -> Scavenger {
        Scavenger::new(self.tasks.clone(), &self.metrics.handler())
    }

    async fn run(&self) {
        let result = run(context(), self.scavenger()).await;
        assert_eq!(result, Ok(None));
    }

    fn gauge(&self, name: &str) -> f64 {
        match self.metrics.named(name).last().map(|r| r.value.clone()) {
            Some(RecordedValue::Gauge(value)) => value,
            other => panic!("{name}: {other:?}"),
        }
    }
}

fn context() -> ActivityContext {
    let now = Utc::now();
    ActivityContext {
        info: ActivityInfo {
            activity_id: "5".to_owned(),
            activity_type: ACTIVITY.to_owned(),
            attempt: 1,
            namespace: "test".to_owned(),
            task_queue: "queue".to_owned(),
            workflow_type: super::super::WORKFLOW_TYPE.to_owned(),
            workflow_execution: WorkflowExecution::default(),
            scheduled_time: now,
            started_time: now,
            deadline: now + chrono::Duration::hours(1),
            heartbeat_timeout: Duration::from_secs(300),
            is_local: false,
            heartbeat_details: None,
        },
        cancel: CancellationToken::new(),
        heartbeat: None,
    }
}

#[tokio::test]
async fn deletes_only_what_nobody_needs() {
    let f = Fixture::new().await;
    let (old, live, never) = (hours_ago(1), hours_ago(-24), None);
    f.queue("expired", 49, &[old; 20]).await;
    f.queue("expired-in-use", 47, &[old; 20]).await;
    f.queue("empty", 49, &[]).await;
    f.queue("empty-in-use", 47, &[]).await;
    f.queue("live", 49, &[live]).await;
    f.queue("no-expiry", 49, &[never]).await;
    f.queue("epoch", 49, &[Some(Default::default())]).await;
    f.queue("mixed", 49, &[old, old, live]).await;
    let mut second_batch = vec![old; 18];
    second_batch.push(live);
    f.queue("live-in-second-batch", 49, &second_batch).await;
    f.queue("temporal-sys-tl-scanner-taskqueue-0", 49, &[old])
        .await;
    f.queue_with("assigned", 49, &[old], |info| {
        info.exclusive_worker_assignment = Some(ExclusiveWorkerAssignment::default());
    })
    .await;
    f.run().await;

    let expected = [
        ("expired", false, vec![]),
        ("expired-in-use", true, vec![]),
        ("empty", false, vec![]),
        ("empty-in-use", true, vec![]),
        ("live", true, vec![1]),
        ("no-expiry", true, vec![1]),
        ("epoch", true, vec![1]),
        ("mixed", true, vec![1, 2, 3]),
        ("live-in-second-batch", true, vec![17, 18, 19]),
        ("temporal-sys-tl-scanner-taskqueue-0", true, vec![]),
        ("assigned", true, vec![]),
    ];
    for (name, exists, ids) in expected {
        assert_eq!(
            (f.exists(name).await, f.task_ids(name).await),
            (exists, ids),
            "{name}"
        );
    }
    assert_eq!(f.gauge("taskqueue_processed"), 11.0);
    assert_eq!(f.gauge("taskqueue_deleted"), 2.0);
    assert_eq!(f.gauge("task_deleted"), 58.0);
    assert_eq!(f.gauge("task_processed"), 67.0);
    let stopped = f.metrics.named("stopped");
    assert_eq!(stopped[0].tags["operation"], "TaskQueueScavenger");
}

#[tokio::test]
async fn keeps_a_queue_that_matching_took_over() {
    let f = Fixture::new().await;
    f.queue("queue", 49, &[]).await;
    let listed = f.tasks.list_task_queue(&ListTaskQueueRequest {
        page_size: 10,
        page_token: Vec::new(),
    });
    let listed = listed.await.unwrap().items.remove(0);
    let taken = f.tasks.update_task_queue(2, &listed.info, 1);
    taken.await.unwrap();

    let (_, status) = f.scavenger().process((&listed).into()).await;
    assert_eq!(status, Status::Done);
    assert!(f.exists("queue").await);
    // The condition does not get better with time.
    assert_eq!(f.faults.calls("DeleteTaskQueue"), 1);
}

#[tokio::test]
async fn goes_through_all_pages() {
    let f = Fixture::new().await;
    for i in 0..70 {
        f.queue(&format!("queue-{i}"), 49, &[]).await;
    }
    f.run().await;
    assert_eq!(f.gauge("taskqueue_deleted"), 70.0);
    assert_eq!(f.faults.calls("ListTaskQueue"), 3);
}

#[tokio::test]
async fn long_queues_wait_for_the_others() {
    let f = Fixture::new().await;
    f.queue("long", 49, &vec![hours_ago(1); 300]).await;
    f.queue("short", 49, &[hours_ago(1)]).await;
    f.run().await;
    assert!(!f.exists("long").await && !f.exists("short").await);
    assert_eq!(f.gauge("task_deleted"), 301.0);
    assert_eq!(f.metrics.named("executor_deferred").len(), 1);
    assert_eq!(f.metrics.named("executor_done").len(), 2);
}

#[tokio::test]
async fn repeats_what_failed() {
    let f = Fixture::new().await;
    f.queue("queue", 49, &[hours_ago(1)]).await;
    f.queue("undeletable", 49, &[]).await;
    for operation in ["ListTaskQueue", "GetTasks", "CompleteTasksLessThan"] {
        f.faults.refuse(operation, 2);
    }
    // Only this is left to the next scan.
    f.faults.refuse("DeleteTaskQueue", 2);
    f.run().await;
    assert!(f.exists("queue").await && f.exists("undeletable").await);
    assert_eq!(f.task_ids("queue").await, Vec::<i64>::new());
    f.run().await;
    assert!(!f.exists("queue").await && !f.exists("undeletable").await);
}

#[tokio::test]
async fn stops_when_cancelled() {
    let f = Fixture::new().await;
    f.queue("queue", 49, &[hours_ago(1)]).await;
    f.faults.refuse("CompleteTasksLessThan", usize::MAX);
    let context = context();
    let cancel = context.cancel.clone();
    let activity = run(context, f.scavenger());
    let (result, ()) = tokio::join!(activity, async {
        while f.faults.calls("CompleteTasksLessThan") < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        cancel.cancel();
    });
    assert!(result.unwrap_err().is_canceled());
    let calls = f.faults.calls("CompleteTasksLessThan");
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(f.faults.calls("CompleteTasksLessThan"), calls);
    assert!(f.exists("queue").await);
    assert_eq!(f.task_ids("queue").await, [1]);
    assert_eq!(f.metrics.named("stopped").len(), 1);
}

#[tokio::test]
async fn calls_come_from_the_system() {
    struct Callers(Mutex<Vec<String>>);
    impl Interceptor for Callers {
        fn admit(&self, _: &Call<'_>) -> Result<(), PersistenceError> {
            let caller = current_caller();
            self.0.lock().unwrap().push(caller.caller_type.to_string());
            Ok(())
        }
    }
    let config = Sql {
        plugin_name: "sqlite".into(),
        database_name: Uuid::new_v4().to_string(),
        connect_attributes: [("mode".to_owned(), "memory".to_owned())].into(),
        ..Sql::default()
    };
    let factory = SqlFactory::new(&config, "active").await.unwrap();
    let callers = Arc::new(Callers(Mutex::default()));
    let calls = Calls::new(RetryPolicy::NEVER, Some(callers.clone()));
    let tasks = TaskManager::new(factory.new_task_store().unwrap(), calls);
    let activity = run(context(), Scavenger::new(tasks, &Handler::noop()));
    let caller = super::super::activity_caller();
    scope::background(caller, activity).await.unwrap();
    assert_eq!(*callers.0.lock().unwrap(), ["background_high"]);
}
