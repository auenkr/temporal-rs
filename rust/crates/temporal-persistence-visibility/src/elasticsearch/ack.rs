//! Completion of Elasticsearch bulk requests (Go processor.bulkAfterAction).

use std::collections::{HashMap, hash_map::Entry};

use serde::Deserialize;
use temporal_common::go::Duration;
use temporal_persistence::{PersistenceError, Result};
use tokio::sync::watch;

use super::BulkRequest;

#[derive(Debug, Deserialize)]
pub struct BulkResponse {
    // Each operation (index, delete, ...) wraps one response item.
    #[serde(default)]
    items: Vec<HashMap<String, Item>>,
}

#[derive(Debug, Deserialize)]
struct Item {
    #[serde(rename = "_id")]
    id: String,
    status: i32,
    error: Option<ErrorDetail>,
}

#[derive(Debug, Deserialize)]
struct ErrorDetail {
    #[serde(rename = "type", default)]
    kind: String,
}

impl BulkResponse {
    /// Whether each document was written. Go resolves duplicate document IDs by greatest numeric
    /// status, first on ties.
    pub(super) fn outcomes(&self) -> HashMap<&str, bool> {
        let mut items = HashMap::<&str, &Item>::new();
        for item in self.items.iter().flat_map(|op| op.values()) {
            let current = items.entry(&item.id).or_insert(item);
            if item.status > current.status {
                *current = item;
            }
        }
        let outcomes = items.into_iter();
        outcomes.map(|(id, item)| (id, item.success())).collect()
    }
}

impl Item {
    fn success(&self) -> bool {
        match self.status {
            200..=299 | 409 => true,
            404 => !self
                .error
                .as_ref()
                .is_some_and(|e| e.kind == "index_not_found_exception"),
            _ => false,
        }
    }
}

/// One waiter per submission, including duplicates of an in-flight task.
pub struct Acknowledgement(watch::Receiver<Option<bool>>);

impl Acknowledgement {
    /// Start the independent processor timeout after enqueueing. Timing out a
    /// waiter does not remove the pending write or cancel other waiters.
    pub async fn wait(mut self, timeout: Duration) -> Result<()> {
        let ready = self.0.wait_for(Option::is_some);
        match tokio::time::timeout(timeout.to_std(), ready).await {
            Ok(Ok(result)) if *result == Some(true) => Ok(()),
            Ok(Ok(_)) => Err(PersistenceError::Unavailable(
                "visibility task received NACK".into(),
            )),
            Ok(Err(_)) => Err(PersistenceError::Other(
                "visibility task processor dropped".into(),
            )),
            Err(_) => Err(PersistenceError::Timeout(format!(
                "visibility task timed out waiting for ACK after {timeout}"
            ))),
        }
    }
}

/// Owned by the processor. Registration and completion must be serialized,
/// without holding a lock while submitting requests or waiting for results.
#[derive(Default)]
pub struct PendingWrites {
    pending: HashMap<String, watch::Sender<Option<bool>>>,
}

impl PendingWrites {
    pub(super) fn subscribe(&self, key: &str) -> Option<Acknowledgement> {
        self.pending
            .get(key)
            .map(|tx| Acknowledgement(tx.subscribe()))
    }

    /// Only enqueue the returned request. Duplicate keys share the first result.
    pub fn register(&mut self, request: BulkRequest) -> (Option<BulkRequest>, Acknowledgement) {
        match self.pending.entry(request.acknowledgement_key.clone()) {
            Entry::Occupied(entry) => (None, Acknowledgement(entry.get().subscribe())),
            Entry::Vacant(entry) => {
                let (tx, rx) = watch::channel(None);
                entry.insert(tx);
                (Some(request), Acknowledgement(rx))
            }
        }
    }

    /// A later deletion makes these writes void. The store would answer with a version conflict,
    /// which is a success.
    pub(super) fn supersede(&mut self, requests: &[BulkRequest]) {
        for request in requests {
            if let Some(tx) = self.pending.remove(&request.acknowledgement_key) {
                tx.send_replace(Some(true));
            }
        }
    }

    /// Complete exactly the submitted batch. Pass None on a failed bulk call.
    pub fn complete(&mut self, requests: &[BulkRequest], response: Option<&BulkResponse>) {
        let outcomes = response.map(BulkResponse::outcomes).unwrap_or_default();
        for request in requests {
            if let Some(tx) = self.pending.remove(&request.acknowledgement_key) {
                let success = outcomes.get(request.id.as_str()) == Some(&true);
                tx.send_replace(Some(success));
            }
        }
    }
}
