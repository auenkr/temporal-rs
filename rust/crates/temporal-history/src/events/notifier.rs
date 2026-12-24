//! Wakes up long polls when a workflow changes.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;
use temporal_proto::temporal::server::api::history::v1::VersionHistories;
use temporal_proto::temporal::server::api::persistence::v1::VersionedTransition;
use tokio::sync::mpsc;

use crate::tasks::WorkflowKey;

#[derive(Clone, Debug, PartialEq)]
pub struct Notification {
    pub workflow: WorkflowKey,
    pub last_first_event_id: i64,
    pub last_first_event_txn_id: i64,
    pub next_event_id: i64,
    pub previous_started_event_id: i64,
    pub workflow_state: WorkflowExecutionState,
    pub workflow_status: WorkflowExecutionStatus,
    pub version_histories: Option<VersionHistories>,
    pub transition_history: Vec<VersionedTransition>,
}

type Subscribers = HashMap<u64, mpsc::Sender<Arc<Notification>>>;

/// Delivers to subscribers directly. Go puts a queue and a goroutine in between, which are not
/// needed because delivery never blocks.
#[derive(Clone, Default)]
pub struct Notifier {
    shared: Arc<Mutex<Shared>>,
}

#[derive(Default)]
struct Shared {
    next_id: u64,
    workflows: HashMap<WorkflowKey, Subscribers>,
}

impl Notifier {
    pub(crate) fn has_subscribers(&self, workflow: &WorkflowKey) -> bool {
        self.lock().workflows.contains_key(workflow)
    }

    /// Subscribes to a workflow until the subscription is dropped.
    pub fn watch(&self, workflow: WorkflowKey) -> Subscription {
        let (sender, receiver) = mpsc::channel(1);
        let mut shared = self.lock();
        let id = shared.next_id;
        shared.next_id += 1;
        let subscribers = shared.workflows.entry(workflow.clone()).or_default();
        subscribers.insert(id, sender);
        drop(shared);
        Subscription {
            notifier: self.clone(),
            workflow,
            id,
            receiver,
        }
    }

    /// Does not wait: a subscriber that has not received the previous notification misses this
    /// one, so subscribers must read the current state after waking up.
    pub fn notify(&self, notification: Notification) {
        let shared = self.lock();
        let Some(subscribers) = shared.workflows.get(&notification.workflow) else {
            return;
        };
        let notification = Arc::new(notification);
        for sender in subscribers.values() {
            let _ = sender.try_send(notification.clone());
        }
    }

    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct Subscription {
    notifier: Notifier,
    workflow: WorkflowKey,
    id: u64,
    receiver: mpsc::Receiver<Arc<Notification>>,
}

impl Subscription {
    pub async fn next(&mut self) -> Arc<Notification> {
        let received = self.receiver.recv().await;
        received.expect("the sender lives as long as the subscription")
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut shared = self.notifier.lock();
        if let Entry::Occupied(mut entry) = shared.workflows.entry(self.workflow.clone()) {
            entry.get_mut().remove(&self.id);
            if entry.get().is_empty() {
                entry.remove();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notification(run_id: &str, next_event_id: i64) -> Notification {
        Notification {
            workflow: WorkflowKey {
                namespace_id: "namespace".to_owned(),
                workflow_id: "workflow".to_owned(),
                run_id: run_id.to_owned(),
            },
            last_first_event_id: 3,
            last_first_event_txn_id: 4,
            next_event_id,
            previous_started_event_id: 5,
            workflow_state: WorkflowExecutionState::Created,
            workflow_status: WorkflowExecutionStatus::Running,
            version_histories: None,
            transition_history: vec![],
        }
    }

    #[tokio::test]
    async fn every_subscriber_of_the_workflow_is_notified() {
        let notifier = Notifier::default();
        let expected = notification("run", 18);
        let mut subscriptions: Vec<_> = (0..3)
            .map(|_| notifier.watch(expected.workflow.clone()))
            .collect();
        let mut other = notifier.watch(notification("other", 1).workflow);
        notifier.notify(expected.clone());
        for subscription in &mut subscriptions {
            assert_eq!(*subscription.next().await, expected);
        }
        assert!(other.receiver.try_recv().is_err());

        drop(subscriptions);
        drop(other);
        assert!(notifier.lock().workflows.is_empty());
        notifier.notify(expected);
    }

    #[tokio::test]
    async fn slow_subscribers_keep_the_first_notification() {
        let notifier = Notifier::default();
        let mut subscription = notifier.watch(notification("run", 0).workflow);
        notifier.notify(notification("run", 1));
        notifier.notify(notification("run", 2));
        assert_eq!(subscription.next().await.next_event_id, 1);
        assert!(subscription.receiver.try_recv().is_err());
    }
}
