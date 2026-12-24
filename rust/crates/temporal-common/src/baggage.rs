//! What the services that work on a request tell each other about it besides the response:
//! counters (Go's metrics context) and names for logs and metrics (`common/contextutil`).
//!
//! Like the headers in [`crate::headers::scope`], this belongs to a Tokio task. A server runs each
//! handler in [`scope`]. The history and matching services send their content in trailers, and
//! clients add what they receive to the baggage of their own request.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub const WORKFLOW_TYPE: &str = "workflow-type";
pub const WORKFLOW_TASK_QUEUE: &str = "workflow-task-queue";
pub const STANDALONE_ACTIVITY_TYPE: &str = "standalone-activity-type";
pub const STANDALONE_ACTIVITY_TASK_QUEUE: &str = "standalone-activity-task-queue";
const ACTIVITY_TYPE: &str = "activity-type-";
const ACTIVITY_TASK_QUEUE: &str = "activity-task-queue-";

tokio::task_local! {
    static CURRENT: Arc<Baggage>;
}

#[derive(Debug, Default)]
pub struct Baggage(Mutex<Content>);

#[derive(Debug, Default)]
struct Content {
    counters: BTreeMap<String, i64>,
    metadata: BTreeMap<String, String>,
    activity_ids: BTreeSet<String>,
    trailers: BTreeMap<&'static str, Vec<u8>>,
}

/// The name for the type of an activity in the metadata.
pub fn activity_type_key(scheduled_event_id: i64) -> String {
    format!("{ACTIVITY_TYPE}{scheduled_event_id}")
}

/// The name for the task queue of an activity in the metadata.
pub fn activity_task_queue_key(scheduled_event_id: i64) -> String {
    format!("{ACTIVITY_TASK_QUEUE}{scheduled_event_id}")
}

/// The baggage of the current request, if any. To work on a request in another task, pass this to
/// [`scope`] there.
pub fn current() -> Option<Arc<Baggage>> {
    CURRENT.try_with(Arc::clone).ok()
}

/// Runs `future` with this baggage instead of that of an outer scope.
pub fn scope<F: Future>(baggage: Arc<Baggage>, future: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(baggage, future)
}

/// Like [`scope`], for code that does not wait.
pub fn sync_scope<T>(baggage: Arc<Baggage>, f: impl FnOnce() -> T) -> T {
    CURRENT.sync_scope(baggage, f)
}

/// Adds to a counter of the current request (`ContextCounterAdd`). Does nothing outside of one.
pub fn add_counter(name: &str, value: i64) {
    let _ = CURRENT.try_with(|baggage| baggage.add_counter(name, value));
}

/// Sets metadata of the current request (`ContextMetadataSet`). Does nothing outside of one.
pub fn set_metadata(key: &str, value: &str) {
    let _ = CURRENT.try_with(|baggage| baggage.set_metadata(key, value));
}

/// Sends a binary trailer with the response of the current request (`grpc.SetTrailer`), in place of
/// one with the same name. Does nothing outside of one.
pub fn set_trailer(name: &'static str, value: Vec<u8>) {
    let _ = CURRENT.try_with(|baggage| baggage.content().trailers.insert(name, value));
}

impl Baggage {
    fn content(&self) -> MutexGuard<'_, Content> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn add_counter(&self, name: &str, value: i64) {
        let mut content = self.content();
        let counter = content.counters.entry(name.to_owned()).or_default();
        *counter = counter.wrapping_add(value);
    }

    pub fn counter(&self, name: &str) -> Option<i64> {
        self.content().counters.get(name).copied()
    }

    pub fn counters(&self) -> BTreeMap<String, i64> {
        self.content().counters.clone()
    }

    pub fn set_metadata(&self, key: &str, value: &str) {
        self.content().metadata.insert(key.into(), value.into());
    }

    pub fn metadata(&self, key: &str) -> Option<String> {
        self.content().metadata.get(key).cloned()
    }

    /// Binary trailers for the caller only. They are not passed on.
    pub fn trailers(&self) -> BTreeMap<&'static str, Vec<u8>> {
        self.content().trailers.clone()
    }

    pub fn all_metadata(&self) -> BTreeMap<String, String> {
        self.content().metadata.clone()
    }

    /// Remembers which activity the request is for, so that the type and task queue can be added
    /// when the workflow is at hand.
    pub fn mark_activity(&self, id: &str) {
        self.content().activity_ids.insert(id.into());
    }

    pub fn marked_activities(&self) -> Vec<String> {
        self.content().activity_ids.iter().cloned().collect()
    }

    /// Type and task queue of the activity, if the metadata has exactly one.
    pub fn activity(&self) -> Option<(String, String)> {
        let content = self.content();
        let only = |prefix: &str| {
            let mut found = content
                .metadata
                .iter()
                .filter(|(key, _)| key.starts_with(prefix));
            let (_, value) = found.next()?;
            found.next().is_none().then(|| value.clone())
        };
        Some((only(ACTIVITY_TYPE)?, only(ACTIVITY_TASK_QUEUE)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn belongs_to_the_request() {
        add_counter("a", 1);
        assert!(current().is_none());
        let baggage = Arc::new(Baggage::default());
        scope(baggage.clone(), async {
            add_counter("a", 1);
            add_counter("a", 2);
            set_metadata(WORKFLOW_TYPE, "type");
            set_trailer("b-bin", vec![1]);
            set_trailer("b-bin", vec![2]);
        })
        .await;
        assert_eq!(baggage.counter("a"), Some(3));
        assert_eq!(baggage.counter("b"), None);
        assert_eq!(baggage.metadata(WORKFLOW_TYPE).unwrap(), "type");
        assert_eq!(baggage.trailers(), [("b-bin", vec![2])].into());
    }

    #[test]
    fn finds_a_single_activity() {
        let baggage = Baggage::default();
        baggage.set_metadata(&activity_type_key(5), "type");
        assert_eq!(baggage.activity(), None);
        baggage.set_metadata(&activity_task_queue_key(5), "queue");
        assert_eq!(baggage.activity(), Some(("type".into(), "queue".into())));
        baggage.set_metadata(&activity_type_key(6), "other");
        assert_eq!(baggage.activity(), None);
    }
}
