use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_dynamicconfig::{Global, Property, Subscription};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{Scheduler, Task, lock, run, wait_for_tasks};

/// Executes tasks in order on a number of workers that can change.
pub struct FifoScheduler<T: ?Sized> {
    sender: mpsc::Sender<Arc<T>>,
    worker_count: Property<i64, Global>,
    subscription: Mutex<Option<Subscription>>,
    shared: Arc<Shared<T>>,
}

struct Shared<T: ?Sized> {
    receiver: tokio::sync::Mutex<mpsc::Receiver<Arc<T>>>,
    stopped: CancellationToken,
    /// Stops each worker.
    workers: Mutex<Vec<CancellationToken>>,
    tracker: TaskTracker,
}

impl<T: Task + ?Sized + 'static> FifoScheduler<T> {
    pub fn new(queue_size: usize, worker_count: Property<i64, Global>) -> Self {
        let (sender, receiver) = mpsc::channel(queue_size);
        Self {
            sender,
            worker_count,
            subscription: Mutex::new(None),
            shared: Arc::new(Shared {
                receiver: tokio::sync::Mutex::new(receiver),
                stopped: CancellationToken::new(),
                workers: Mutex::default(),
                tracker: TaskTracker::new(),
            }),
        }
    }
}

impl<T: Task + ?Sized + 'static> Shared<T> {
    fn set_worker_count(self: &Arc<Self>, count: i64, runtime: &Handle) {
        let Ok(count) = usize::try_from(count) else {
            tracing::error!(
                count,
                "Target worker pool size is negative. Please fix the dynamic config."
            );
            return;
        };
        let mut workers = lock(&self.workers);
        // The callback of the subscription may still run after the scheduler has stopped.
        if self.stopped.is_cancelled() || count == workers.len() {
            return;
        }
        if count < workers.len() {
            workers.drain(count..).for_each(|worker| worker.cancel());
        }
        while workers.len() < count {
            let stop = self.stopped.child_token();
            let worker = self.clone().work(stop.clone());
            self.tracker.spawn_on(worker, runtime);
            workers.push(stop);
        }
        tracing::info!(count, "updated worker pool size");
    }

    async fn work(self: Arc<Self>, stop: CancellationToken) {
        loop {
            let task = tokio::select! {
                biased;
                () = stop.cancelled() => return,
                task = self.next() => task,
            };
            let Some(task) = task else {
                return;
            };
            run(&*task, &self.stopped).await;
        }
    }

    /// No task is lost if the caller stops waiting.
    async fn next(&self) -> Option<Arc<T>> {
        let mut receiver = self.receiver.lock().await;
        receiver.recv().await
    }
}

#[async_trait]
impl<T: Task + ?Sized + 'static> Scheduler<T> for FifoScheduler<T> {
    fn start(&self) {
        let mut subscription = lock(&self.subscription);
        if subscription.is_some() || self.shared.stopped.is_cancelled() {
            return;
        }
        let runtime = Handle::current();
        let shared = self.shared.clone();
        let (count, new) = self.worker_count.subscribe((), {
            let runtime = runtime.clone();
            move |count| shared.set_worker_count(count, &runtime)
        });
        *subscription = Some(new);
        self.shared.set_worker_count(count, &runtime);
    }

    /// Does not wait for tasks that run.
    async fn stop(&self) {
        let shared = &self.shared;
        {
            let _workers = lock(&shared.workers);
            shared.stopped.cancel();
        }
        let subscription = lock(&self.subscription).take();
        drop(subscription);

        // The workers have let go of the receiver, or are about to.
        let mut receiver = shared.receiver.lock().await;
        receiver.close();
        while let Some(task) = receiver.recv().await {
            task.abort();
        }
        drop(receiver);
        let tracker = shared.tracker.clone();
        tokio::spawn(async move { wait_for_tasks(&tracker, "fifo").await });
    }

    async fn submit(&self, task: Arc<T>) {
        if let Err(err) = self.sender.send(task).await {
            err.0.abort();
        }
    }

    fn try_submit(&self, task: Arc<T>) -> bool {
        match self.sender.try_send(task) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => false,
            Err(mpsc::error::TrySendError::Closed(task)) => {
                task.abort();
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::scheduler::testing::{Outcome, TestTask};

    fn scheduler(queue_size: usize, workers: i64) -> FifoScheduler<TestTask> {
        FifoScheduler::new(queue_size, Property::fixed(workers))
    }

    #[tokio::test(start_paused = true)]
    async fn runs_tasks() {
        let scheduler = scheduler(1, 1);
        scheduler.start();
        let good = TestTask::new(1);
        let bad = TestTask::failing(2, 1);
        let retried = TestTask::failing(3, 2).retried();
        for task in [&good, &bad, &retried] {
            scheduler.submit(task.clone()).await;
        }
        assert_eq!(good.done().await, Outcome::Acked);
        assert_eq!(bad.done().await, Outcome::Nacked);
        assert_eq!(retried.done().await, Outcome::Acked);
        assert_eq!(retried.executions.load(Ordering::SeqCst), 3);
        scheduler.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn is_full() {
        let scheduler = scheduler(1, 0);
        scheduler.start();
        let queued = TestTask::new(1);
        assert!(scheduler.try_submit(queued.clone()));
        assert!(!scheduler.try_submit(TestTask::new(2)));

        scheduler.stop().await;
        assert_eq!(queued.done().await, Outcome::Aborted);
        for task in [TestTask::new(3), TestTask::new(4)] {
            assert!(scheduler.try_submit(task.clone()));
            assert_eq!(task.done().await, Outcome::Aborted);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stops_while_a_task_runs() {
        let scheduler = scheduler(1, 1);
        scheduler.start();
        let running = TestTask::failing(1, 1).blocked();
        scheduler.submit(running.clone()).await;
        running.started().await;
        let waiting = TestTask::new(2);
        scheduler.submit(waiting.clone()).await;

        scheduler.stop().await;
        assert_eq!(waiting.done().await, Outcome::Aborted);
        assert_eq!(running.outcome(), None);
        running.unblock();
        assert_eq!(running.done().await, Outcome::Aborted);
    }

    #[tokio::test(start_paused = true)]
    async fn changes_the_number_of_workers() {
        let scheduler = scheduler(10, 0);
        scheduler.start();
        let shared = &scheduler.shared;
        let runtime = Handle::current();
        let running = || async {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            shared.tracker.len()
        };
        for count in [3, 5, 1, -1, 2] {
            shared.set_worker_count(count, &runtime);
            let expected = if count < 0 { 1 } else { count as usize };
            assert_eq!(running().await, expected);
        }
        scheduler.stop().await;
        shared.set_worker_count(4, &runtime);
        assert_eq!(running().await, 0);
    }
}
