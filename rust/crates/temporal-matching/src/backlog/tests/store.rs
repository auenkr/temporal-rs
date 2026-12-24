//! A task store in memory. Port of `testTaskManager` in `matching_engine_test.go`.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use temporal_persistence::Stored;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskQueueInfo};
use tokio::sync::RwLock;

use crate::backlog::store::{
    CompleteTasks, GetTasks, NewTask, QueueId, Result, StoreError, StoredQueue, TaskStore,
};
use crate::error::Error;
use crate::fair_level::FairLevel;
use crate::lock;

/// Failures that a request can have, with a probability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Fault {
    UpdateInternal,
    CreateConditionFailed,
    CreateUnavailable,
    CreatePersistenceLimit,
    CreateConcurrentLimit,
    GetUnavailable,
}

#[derive(Debug, Clone, Default)]
pub struct Queue {
    /// 0 if the queue does not exist.
    pub range_id: i64,
    pub info: Stored<TaskQueueInfo>,
    pub tasks: BTreeMap<(usize, FairLevel), AllocatedTaskInfo>,
    pub created_tasks: usize,
    pub created_batches: usize,
    pub reads: usize,
    /// Including failed ones.
    pub updates: usize,
}

#[derive(Default)]
pub struct FakeStore {
    is_fair: bool,
    queues: Mutex<BTreeMap<String, Queue>>,
    faults: Mutex<BTreeMap<Fault, f64>>,
    /// How long most requests take at most, before and after they have an effect.
    delay: Mutex<Duration>,
    /// Tasks are not written while this is locked for writing.
    pub gate: RwLock<()>,
}

impl FakeStore {
    pub fn new(is_fair: bool) -> Self {
        Self {
            is_fair,
            ..Self::default()
        }
    }

    pub fn set_fault(&self, fault: Fault, probability: f64) {
        lock(&self.faults).insert(fault, probability);
    }

    pub fn set_delay(&self, delay: Duration) {
        *lock(&self.delay) = delay;
    }

    pub fn queue(&self, name: &str) -> Queue {
        lock(&self.queues).get(name).cloned().unwrap_or_default()
    }

    /// Lets another node take the lease.
    pub fn steal(&self, name: &str) {
        self.change(name, |queue| queue.range_id += 1);
    }

    fn change<T>(&self, name: &str, f: impl FnOnce(&mut Queue) -> T) -> T {
        f(lock(&self.queues).entry(name.to_owned()).or_default())
    }

    fn has(&self, fault: Fault) -> bool {
        let probability = lock(&self.faults).get(&fault).copied();
        probability.is_some_and(|probability| rand::random::<f64>() < probability)
    }

    async fn wait(&self) {
        let max = *lock(&self.delay);
        if !max.is_zero() && rand::random::<f64>() < 0.9 {
            tokio::time::sleep(max.mul_f64(rand::random())).await;
        }
    }

    fn check(&self, is_valid: bool, operation: &str) -> Result<()> {
        if is_valid {
            return Ok(());
        }
        let message = format!("invalid {operation} request, fairness: {}", self.is_fair);
        Err(Error::internal(message).into())
    }
}

fn lost_lease(operation: &str) -> StoreError {
    StoreError::ConditionFailed(format!("{operation} failed, range id mismatch"))
}

#[async_trait]
impl TaskStore for FakeStore {
    async fn create_task_queue(&self, queue: &StoredQueue) -> Result<()> {
        self.wait().await;
        let result = self.change(&queue.info.name, |stored| {
            if stored.range_id != 0 {
                return Err(lost_lease("create task queue"));
            }
            stored.range_id = queue.range_id;
            stored.info = queue.info.clone();
            Ok(())
        });
        self.wait().await;
        result
    }

    async fn get_task_queue(&self, id: &QueueId) -> Result<Option<StoredQueue>> {
        let queue = self.queue(&id.name);
        Ok((queue.range_id != 0).then_some(StoredQueue {
            range_id: queue.range_id,
            info: queue.info,
        }))
    }

    async fn update_task_queue(&self, queue: &StoredQueue, prev_range_id: i64) -> Result<()> {
        self.wait().await;
        if self.has(Fault::UpdateInternal) {
            return Err(Error::internal("Fake Internal").into());
        }
        let result = self.change(&queue.info.name, |stored| {
            stored.updates += 1;
            if stored.range_id != prev_range_id {
                return Err(lost_lease("update task queue"));
            }
            stored.range_id = queue.range_id;
            stored.info = queue.info.clone();
            Ok(())
        });
        self.wait().await;
        result
    }

    async fn create_tasks(
        &self,
        queue: &StoredQueue,
        tasks: &[NewTask],
        update_metadata: bool,
    ) -> Result<bool> {
        let _open = self.gate.read().await;
        self.wait().await;
        if self.has(Fault::CreateConditionFailed) {
            return Err(lost_lease("fake create tasks"));
        }
        if self.has(Fault::CreateUnavailable) {
            return Err(Error::unavailable("Fake Unavailable").into());
        }
        for (fault, cause) in [
            (
                Fault::CreatePersistenceLimit,
                ResourceExhaustedCause::PersistenceLimit,
            ),
            (
                Fault::CreateConcurrentLimit,
                ResourceExhaustedCause::ConcurrentLimit,
            ),
        ] {
            if self.has(fault) {
                let scope = ResourceExhaustedScope::System;
                return Err(Error::resource_exhausted(cause, scope, "Fake limit").into());
            }
        }
        for NewTask { task, .. } in tasks {
            self.check((task.task_pass != 0) == self.is_fair, "create tasks")?;
        }
        let result = self.change(&queue.info.name, |stored| {
            if stored.range_id != queue.range_id {
                return Err(lost_lease("create tasks"));
            }
            for NewTask { task, subqueue } in tasks {
                assert!(task.task_id > 0, "invalid task ID {}", task.task_id);
                let key = (*subqueue, FairLevel::of_task(task));
                let previous = stored.tasks.insert(key, (**task).clone());
                assert!(previous.is_none(), "duplicate task {key:?}");
                stored.created_tasks += 1;
            }
            stored.created_batches += 1;
            if update_metadata {
                stored.info = queue.info.clone();
            }
            Ok(update_metadata)
        });
        self.wait().await;
        result
    }

    async fn get_tasks(&self, id: &QueueId, request: &GetTasks) -> Result<Vec<AllocatedTaskInfo>> {
        let is_valid = if self.is_fair {
            request.min.pass >= 1 && request.exclusive_max_id == i64::MAX
        } else {
            request.min.pass == 0
        };
        self.check(is_valid, "get tasks")?;
        self.wait().await;
        if self.has(Fault::GetUnavailable) {
            return Err(Error::unavailable("GetTasks operation failed").into());
        }
        let tasks = self.change(&id.name, |stored| {
            stored.reads += 1;
            let first = (request.subqueue, request.min);
            let last = (request.subqueue, FairLevel::MAX);
            let tasks = stored.tasks.range(first..=last).map(|(_, task)| task);
            let tasks = tasks.filter(|task| task.task_id < request.exclusive_max_id);
            let size = usize::try_from(request.page_size).unwrap();
            tasks.take(size).cloned().collect()
        });
        self.wait().await;
        Ok(tasks)
    }

    async fn complete_tasks_less_than(
        &self,
        id: &QueueId,
        request: &CompleteTasks,
    ) -> Result<Option<i64>> {
        let is_valid = if self.is_fair {
            request.max.pass >= 1
        } else {
            request.max.pass == 0 && request.condition_range_id.is_none()
        };
        self.check(is_valid, "complete tasks")?;
        self.wait().await;
        let result = self.change(&id.name, |stored| {
            let condition = request.condition_range_id;
            if condition.is_some_and(|range_id| range_id != stored.range_id) {
                return Err(lost_lease("complete tasks"));
            }
            stored.tasks.retain(|(subqueue, level), _| {
                *subqueue != request.subqueue || *level >= request.max
            });
            Ok(None)
        });
        self.wait().await;
        result
    }
}
