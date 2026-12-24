//! Queries that wait for the next workflow task (`query.go`, `query_registry.go`).
//!
//! Go keeps answered queries in the registry until the request fetches the answer. Here the
//! request has a [`BufferedQuery`], which gets the answer and outlives the registry.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use temporal_proto::temporal::api::enums::v1::QueryResultType;
use temporal_proto::temporal::api::query::v1::{WorkflowQuery, WorkflowQueryResult};
use tokio::sync::watch;
use uuid::Uuid;

use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq)]
pub enum QueryCompletion {
    /// The worker answered, possibly with an error.
    Succeeded(WorkflowQueryResult),
    /// Matching can dispatch the query without a new workflow task.
    Unblocked,
    Failed(Error),
}

impl QueryCompletion {
    fn validate(&self) -> Result<()> {
        let Self::Succeeded(result) = self else {
            return Ok(());
        };
        let has_answer = result.answer.is_some();
        let has_error = !result.error_message.is_empty();
        let is_valid = match result.result_type() {
            QueryResultType::Answered => has_answer && !has_error,
            QueryResultType::Failed => !has_answer && has_error,
            QueryResultType::Unspecified => false,
        };
        if is_valid {
            return Ok(());
        }
        Err(Error::internal("query completion state invalid"))
    }
}

/// Go's `consts.ErrBufferedQueryCleared`.
pub fn buffered_query_cleared() -> Error {
    Error::unavailable("buffered query cleared, please retry")
}

struct Entry {
    query: WorkflowQuery,
    completion: watch::Sender<Option<QueryCompletion>>,
}

type Entries = BTreeMap<String, Entry>;

/// The queries that are not answered yet. Belongs to mutable state. When both are dropped, the
/// waiting requests get [`buffered_query_cleared`].
#[derive(Default)]
pub struct QueryRegistry(Arc<Mutex<Entries>>);

impl QueryRegistry {
    fn entries(&self) -> MutexGuard<'_, Entries> {
        lock(&self.0)
    }

    pub fn buffer(&self, query: WorkflowQuery) -> BufferedQuery {
        let id = Uuid::new_v4().to_string();
        let (completion, receiver) = watch::channel(None);
        self.entries()
            .insert(id.clone(), Entry { query, completion });
        BufferedQuery {
            id,
            completion: receiver,
            registry: Arc::downgrade(&self.0),
        }
    }

    pub fn has_buffered(&self) -> bool {
        !self.entries().is_empty()
    }

    pub fn buffered_ids(&self) -> Vec<String> {
        self.entries().keys().cloned().collect()
    }

    pub fn query(&self, id: &str) -> Result<WorkflowQuery> {
        let entries = self.entries();
        let entry = entries.get(id).ok_or_else(missing)?;
        Ok(entry.query.clone())
    }

    /// Fails if the query is completed already, or if its request does not wait any longer.
    pub fn complete(&self, id: &str, completion: QueryCompletion) -> Result<()> {
        let mut entries = self.entries();
        if !entries.contains_key(id) {
            return Err(missing());
        }
        completion.validate()?;
        if let Some(entry) = entries.remove(id) {
            entry.completion.send_replace(Some(completion));
        }
        Ok(())
    }
}

fn lock(entries: &Mutex<Entries>) -> MutexGuard<'_, Entries> {
    entries.lock().unwrap_or_else(PoisonError::into_inner)
}

fn missing() -> Error {
    Error::internal("query does not exist")
}

/// A waiting request. Dropping it removes the query.
pub struct BufferedQuery {
    id: String,
    completion: watch::Receiver<Option<QueryCompletion>>,
    registry: Weak<Mutex<Entries>>,
}

impl BufferedQuery {
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Does not need the workflow lock.
    pub async fn wait(&mut self) -> QueryCompletion {
        let completion = self.completion.wait_for(Option::is_some).await;
        let completion = completion.ok().and_then(|completion| completion.clone());
        completion.unwrap_or_else(|| QueryCompletion::Failed(buffered_query_cleared()))
    }
}

impl Drop for BufferedQuery {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            lock(&registry).remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::common::v1::Payloads;

    use super::*;

    fn result(kind: QueryResultType, has_answer: bool, error: &str) -> QueryCompletion {
        QueryCompletion::Succeeded(WorkflowQueryResult {
            result_type: kind as i32,
            answer: has_answer.then(Payloads::default),
            error_message: error.to_owned(),
            ..Default::default()
        })
    }

    fn query(name: &str) -> WorkflowQuery {
        WorkflowQuery {
            query_type: name.to_owned(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn completions() {
        use QueryResultType::*;
        let valid = [
            result(Answered, true, ""),
            result(Failed, false, "error"),
            QueryCompletion::Unblocked,
            QueryCompletion::Failed(Error::internal("error")),
        ];
        let registry = QueryRegistry::default();
        for completion in valid {
            let mut waiter = registry.buffer(query("name"));
            assert!(registry.has_buffered());
            assert_eq!(registry.buffered_ids(), [waiter.id()]);
            assert_eq!(registry.query(waiter.id()), Ok(query("name")));
            registry.complete(waiter.id(), completion.clone()).unwrap();
            assert!(!registry.has_buffered());
            let again = registry.complete(waiter.id(), completion.clone());
            assert_eq!(again, Err(missing()));
            // The answer remains.
            assert_eq!(waiter.wait().await, completion);
            assert_eq!(waiter.wait().await, completion);
        }

        let invalid = [
            result(Unspecified, false, ""),
            result(Answered, false, ""),
            result(Answered, true, "error"),
            result(Failed, true, ""),
            result(Failed, true, "error"),
            result(Failed, false, ""),
        ];
        let waiter = registry.buffer(query("name"));
        for completion in invalid {
            let refused = registry.complete(waiter.id(), completion);
            let expected = Error::internal("query completion state invalid");
            assert_eq!(refused, Err(expected));
            assert!(registry.has_buffered());
        }
    }

    #[tokio::test]
    async fn requests_and_registry_end() {
        let registry = QueryRegistry::default();
        let dropped = registry.buffer(query("dropped"));
        let mut answered = registry.buffer(query("answered"));
        let mut waiting = registry.buffer(query("waiting"));
        assert_eq!(registry.buffered_ids().len(), 3);
        let id = dropped.id().to_owned();
        drop(dropped);
        assert_eq!(registry.query(&id), Err(missing()));
        let unblocked = QueryCompletion::Unblocked;
        registry
            .complete(answered.id(), unblocked.clone())
            .unwrap();

        drop(registry);
        assert_eq!(answered.wait().await, unblocked);
        let cleared = QueryCompletion::Failed(buffered_query_cleared());
        assert_eq!(waiting.wait().await, cleared);
    }
}
