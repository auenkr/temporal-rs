use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use async_trait::async_trait;
use tokio::sync::{Semaphore, watch};

use super::{Scheduler, Task};
use crate::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Acked,
    Nacked,
    Aborted,
    Rescheduled,
}

pub struct TestTask {
    pub key: u32,
    pub executions: AtomicU32,
    /// How many executions fail.
    failures: u32,
    retried: bool,
    permits: Semaphore,
    started: watch::Sender<bool>,
    outcome: watch::Sender<Option<Outcome>>,
}

impl TestTask {
    pub fn new(key: u32) -> Arc<Self> {
        Self::failing(key, 0)
    }

    pub fn failing(key: u32, failures: u32) -> Arc<Self> {
        Arc::new(Self {
            key,
            executions: AtomicU32::new(0),
            failures,
            retried: false,
            permits: Semaphore::new(1000),
            started: watch::Sender::new(false),
            outcome: watch::Sender::new(None),
        })
    }

    /// Asks the worker to execute it again after a failure.
    pub fn retried(self: Arc<Self>) -> Arc<Self> {
        let mut task = Arc::into_inner(self).expect("not shared");
        task.retried = true;
        Arc::new(task)
    }

    /// Does not finish before [`TestTask::unblock`].
    pub fn blocked(self: Arc<Self>) -> Arc<Self> {
        let mut task = Arc::into_inner(self).expect("not shared");
        task.permits = Semaphore::new(0);
        Arc::new(task)
    }

    pub fn unblock(&self) {
        self.permits.add_permits(1000);
    }

    pub async fn started(&self) {
        let mut started = self.started.subscribe();
        started.wait_for(|started| *started).await.unwrap();
    }

    pub fn outcome(&self) -> Option<Outcome> {
        *self.outcome.borrow()
    }

    pub async fn done(&self) -> Outcome {
        let mut outcome = self.outcome.subscribe();
        let outcome = outcome.wait_for(Option::is_some).await.unwrap();
        outcome.unwrap()
    }

    fn finish(&self, outcome: Outcome) {
        let previous = self.outcome.send_replace(Some(outcome));
        assert_eq!(previous, None, "finished twice");
    }
}

#[async_trait]
impl Task for TestTask {
    type Error = ();

    async fn execute(&self) -> Result<(), ()> {
        self.started.send_replace(true);
        self.permits.acquire().await.unwrap().forget();
        let execution = self.executions.fetch_add(1, Ordering::SeqCst);
        if execution < self.failures {
            Err(())
        } else {
            Ok(())
        }
    }

    fn handle_error(&self, (): ()) -> Result<(), ()> {
        Err(())
    }

    fn retry_delay(&self, _: Duration, _: i32, (): &()) -> Option<Duration> {
        self.retried.then_some(Duration::MILLISECOND)
    }

    fn abort(&self) {
        self.finish(Outcome::Aborted);
    }

    fn ack(&self) {
        self.finish(Outcome::Acked);
    }

    fn nack(&self, (): ()) {
        self.finish(Outcome::Nacked);
    }

    fn reschedule(&self) {
        self.finish(Outcome::Rescheduled);
    }
}

/// Keeps the tasks it accepts.
pub struct TestScheduler {
    pub tasks: std::sync::Mutex<Vec<Arc<TestTask>>>,
    pub accepts: std::sync::atomic::AtomicBool,
}

impl TestScheduler {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            tasks: std::sync::Mutex::default(),
            accepts: true.into(),
        })
    }

    pub fn keys(&self) -> Vec<u32> {
        self.tasks.lock().unwrap().iter().map(|t| t.key).collect()
    }
}

#[async_trait]
impl Scheduler<TestTask> for TestScheduler {
    fn start(&self) {}

    async fn stop(&self) {}

    async fn submit(&self, task: Arc<TestTask>) {
        self.tasks.lock().unwrap().push(task);
    }

    fn try_submit(&self, task: Arc<TestTask>) -> bool {
        let accepts = self.accepts.load(Ordering::SeqCst);
        if accepts {
            self.tasks.lock().unwrap().push(task);
        }
        accepts
    }
}
