//! Writes that the secondary store never got before the writing mode excluded it.
//!
//! A full bulk worker takes no more writes. Their tasks try again, and end in the primary store alone
//! once the mode is `off`. Go's tasks still wait for the worker then, and the write goes out when the
//! store is back. Here the process remembers which runs the store lacks, and History writes their
//! current state later. Nothing is stored: after a restart, compare the stores explicitly.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use temporal_persistence::{PersistenceError, Result};
use temporal_persistence_visibility_manager::{
    DeleteWorkflowExecutionRequest, VisibilityManager, VisibilityRequestBase,
};
use tokio::{
    sync::Notify,
    task::JoinSet,
    time::{self, Instant},
};

use super::{Executions, document_id, evidence::Deletions};

/// Runs to remember. Each takes a few hundred bytes.
const CAPACITY: usize = 50_000;
/// A failed write whose task has not been seen for this long has ended elsewhere.
const ABANDONED: Duration = Duration::from_secs(3600);
const RETRY: Duration = Duration::from_secs(5);
const MAX_RETRY: Duration = Duration::from_secs(60);
/// The first runs show whether the store is back. Then more go out at once.
const PROBE: usize = 8;
const BATCH: usize = 256;
/// Longer than any wait for the store, for a workflow that stays locked.
const LIMIT: Duration = Duration::from_secs(300);

/// What the secondary store lacks: the latest record of a run in the primary one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Debt {
    pub shard_id: i32,
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub task_id: i64,
    pub closed: bool,
    /// See [`super::Run::ownership`].
    pub ownership: String,
}

impl Debt {
    pub(crate) fn new(base: &VisibilityRequestBase, closed: bool, ownership: String) -> Self {
        Self {
            shard_id: base.shard_id,
            namespace_id: base.namespace_id.clone(),
            workflow_id: base.execution.workflow_id.clone(),
            run_id: base.execution.run_id.clone(),
            task_id: base.task_id,
            closed,
            ownership,
        }
    }
}

/// What became of a [`Debt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rewrite {
    Written,
    /// The run is gone or in another state. If that is to be recorded, a task is on its way.
    Outdated,
    /// The shard has had another owner since, which may have deleted the record.
    Lost,
}

#[derive(Clone)]
enum Owed {
    Record(Debt),
    Deletion(DeleteWorkflowExecutionRequest),
}

struct Entry {
    /// The latest version that did not reach the store.
    failed: i64,
    /// Set once the primary store alone has a record. Until then the task takes care of it.
    owed: Option<Owed>,
    /// A record may be on its way, so a deletion has to follow it.
    sent: bool,
    attempts: u32,
    revision: u64,
    at: Instant,
}

#[derive(Default)]
struct Ledger {
    entries: HashMap<String, Entry>,
    revision: u64,
    forgotten: usize,
}

impl Ledger {
    /// The entry of a document, which counts as changed. There is none if the ledger is full.
    fn entry(&mut self, id: &str, capacity: usize) -> Option<&mut Entry> {
        let now = Instant::now();
        if !self.entries.contains_key(id) && self.entries.len() >= capacity {
            self.entries
                .retain(|_, e| e.owed.is_some() || now - e.at < ABANDONED);
            if self.entries.len() >= capacity {
                if self.forgotten == 0 {
                    tracing::warn!(
                        capacity,
                        "Too many runs lack a record in the secondary visibility store. \
                         Compare the stores when it is back"
                    );
                }
                self.forgotten += 1;
                return None;
            }
        }
        self.revision += 1;
        let entry = self.entries.entry(id.to_owned()).or_insert(Entry {
            failed: 0,
            owed: None,
            sent: false,
            attempts: 0,
            revision: 0,
            at: now,
        });
        entry.revision = self.revision;
        entry.at = now;
        Some(entry)
    }

    fn owed(&self) -> usize {
        self.entries.values().filter(|e| e.owed.is_some()).count()
    }
}

struct Due {
    id: String,
    revision: u64,
    owed: Owed,
}

/// Shared by the bulk processor of the secondary store and the manager of both stores.
pub struct Debts {
    /// Also knows which documents have a write in the processor.
    pub(super) deletions: Arc<Deletions>,
    ledger: Mutex<Ledger>,
    added: Notify,
    capacity: usize,
}

impl Default for Debts {
    fn default() -> Self {
        Self::with_capacity(CAPACITY)
    }
}

impl Debts {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            deletions: Arc::default(),
            ledger: Mutex::default(),
            added: Notify::new(),
            capacity,
        }
    }

    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// No worker took this write.
    pub(super) fn rejected(&self, id: &str, version: i64) {
        if let Some(entry) = self.ledger().entry(id, self.capacity) {
            entry.failed = entry.failed.max(version);
        }
    }

    /// The store has this write or a newer one.
    pub(super) fn delivered(&self, id: &str, version: i64) {
        let mut ledger = self.ledger();
        if ledger.entries.get(id).is_some_and(|e| e.failed <= version) {
            ledger.entries.remove(id);
        }
    }

    /// Only the primary store got this record.
    pub(crate) fn excluded(&self, debt: Debt) {
        let id = document_id(&debt.workflow_id, &debt.run_id);
        let mut ledger = self.ledger();
        let kept = self.deletions.outstanding(&id);
        if kept.is_none() && !ledger.entries.contains_key(&id) {
            return;
        }
        let Some(entry) = ledger.entry(&id, self.capacity) else {
            return;
        };
        entry.failed = entry.failed.max(kept.unwrap_or_default());
        match &entry.owed {
            Some(Owed::Deletion(_)) => return,
            Some(Owed::Record(old)) if old.task_id > debt.task_id => return,
            _ => entry.owed = Some(Owed::Record(debt)),
        }
        self.added.notify_one();
    }

    /// Only the primary store deleted this record. Without a write that is missing or may still
    /// arrive, that is what the writing mode asks for.
    pub(crate) fn excluded_deletion(&self, request: &DeleteWorkflowExecutionRequest) {
        let id = document_id(&request.workflow_id, &request.run_id);
        let mut ledger = self.ledger();
        let Some(entry) = ledger.entries.get(&id) else {
            return;
        };
        if !entry.sent && entry.failed < request.task_id {
            ledger.entries.remove(&id);
        } else if let Some(entry) = ledger.entry(&id, self.capacity) {
            entry.failed = entry.failed.max(request.task_id);
            entry.owed = Some(Owed::Deletion(request.clone()));
            self.added.notify_one();
        }
    }

    /// Takes those that were tried least. A write in the processor may still arrive.
    fn due(&self, count: usize) -> Vec<Due> {
        let mut ledger = self.ledger();
        let mut due: Vec<_> = ledger
            .entries
            .iter_mut()
            .filter(|(id, entry)| match entry.owed {
                Some(Owed::Record(_)) => self.deletions.outstanding(id).is_none(),
                Some(Owed::Deletion(_)) => true,
                None => false,
            })
            .collect();
        if due.len() > count {
            due.select_nth_unstable_by_key(count, |(_, entry)| entry.attempts);
            due.truncate(count);
        }
        due.into_iter()
            .filter_map(|(id, entry)| {
                entry.sent = true;
                entry.attempts = entry.attempts.saturating_add(1);
                Some(Due {
                    id: id.clone(),
                    revision: entry.revision,
                    owed: entry.owed.clone()?,
                })
            })
            .collect()
    }

    fn settle(&self, due: &Due, outcome: Rewrite) {
        let mut ledger = self.ledger();
        // A newer record or a deletion may have come in between.
        let Some(entry) = ledger.entries.get_mut(&due.id) else {
            return;
        };
        if entry.revision != due.revision {
            return;
        }
        match outcome {
            Rewrite::Written => drop(ledger.entries.remove(&due.id)),
            Rewrite::Outdated => {
                entry.owed = None;
                entry.at = Instant::now();
            }
            Rewrite::Lost => {
                tracing::warn!(
                    document = due.id,
                    "The secondary visibility store lacks a record of a shard that moved"
                );
                ledger.entries.remove(&due.id);
            }
        }
    }

    async fn pay(
        &self,
        due: &Due,
        store: &dyn VisibilityManager,
        executions: &dyn Executions,
    ) -> Result<Rewrite> {
        let write = async {
            match &due.owed {
                Owed::Record(debt) => executions.rewrite(debt, store).await,
                Owed::Deletion(request) => {
                    let deleted = store.delete_workflow_execution(request).await;
                    deleted.map(|()| Rewrite::Written)
                }
            }
        };
        time::timeout(LIMIT, write)
            .await
            .unwrap_or_else(|_| Err(PersistenceError::Timeout("visibility rewrite".into())))
    }

    /// Writes what is owed, whatever the mode is, until the task is aborted.
    pub(crate) async fn run(
        self: Arc<Self>,
        store: Arc<dyn VisibilityManager>,
        executions: Arc<dyn Executions>,
    ) {
        let (mut size, mut delay) = (PROBE, RETRY);
        loop {
            let owed = self.ledger().owed();
            if owed == 0 {
                self.added.notified().await;
                (size, delay) = (PROBE, RETRY);
                time::sleep(delay).await;
                continue;
            }
            let mut writes = JoinSet::new();
            for due in self.due(size) {
                let (debts, store, executions) = (self.clone(), store.clone(), executions.clone());
                writes.spawn(async move {
                    let outcome = debts.pay(&due, store.as_ref(), executions.as_ref()).await;
                    if let Ok(outcome) = outcome {
                        debts.settle(&due, outcome);
                    }
                    outcome
                });
            }
            let (mut settled, mut written, mut failure) = (0, 0, None);
            while let Some(result) = writes.join_next().await {
                match result {
                    Ok(Ok(outcome)) => {
                        settled += 1;
                        written += usize::from(outcome == Rewrite::Written);
                    }
                    Ok(Err(error)) => failure = Some(error.to_string()),
                    Err(error) => failure = Some(error.to_string()),
                }
            }
            if settled > 0 {
                tracing::info!(written, settled, owed, "Recovered visibility records");
                (size, delay) = (BATCH, RETRY);
                continue;
            }
            if let Some(error) = failure {
                tracing::debug!(error, owed, "The secondary visibility store is not back");
                delay = (delay * 2).min(MAX_RETRY);
            }
            size = PROBE;
            time::sleep(delay).await;
        }
    }

    /// Call this when the process ends. Nobody else knows of these runs.
    pub(crate) fn report(&self) {
        let ledger = self.ledger();
        let (owed, forgotten) = (ledger.owed(), ledger.forgotten);
        if owed + forgotten > 0 {
            tracing::warn!(
                owed,
                forgotten,
                "Stopped while the secondary visibility store lacks records. Compare the stores"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use async_trait::async_trait;
    use temporal_persistence_visibility_manager::UpsertWorkflowExecutionRequest;
    use temporal_proto::temporal::api::common::v1::WorkflowExecution;

    use super::*;
    use crate::{
        elasticsearch::{Existence, Run},
        manager::testing::{FakeStore, manager},
    };

    /// A History in which some runs exist.
    #[derive(Default)]
    struct Workflows {
        running: Mutex<HashSet<String>>,
        lost: Mutex<bool>,
        reads: Mutex<usize>,
    }

    impl Workflows {
        fn with(runs: &[&str]) -> Arc<Self> {
            let workflows = Self::default();
            let names = runs.iter().map(|run| (*run).to_owned());
            workflows.running.lock().unwrap().extend(names);
            Arc::new(workflows)
        }
    }

    #[async_trait]
    impl Executions for Workflows {
        fn ownership(&self, _: i32) -> Option<String> {
            None
        }

        async fn existence(&self, _: &[Run], _: Instant) -> Vec<Existence> {
            unreachable!("only the processor asks")
        }

        async fn rewrite(&self, debt: &Debt, store: &dyn VisibilityManager) -> Result<Rewrite> {
            *self.reads.lock().unwrap() += 1;
            if *self.lost.lock().unwrap() {
                return Ok(Rewrite::Lost);
            }
            if debt.closed || !self.running.lock().unwrap().contains(&debt.run_id) {
                return Ok(Rewrite::Outdated);
            }
            let request = UpsertWorkflowExecutionRequest { base: base(debt) };
            store.upsert_workflow_execution(&request).await?;
            Ok(Rewrite::Written)
        }
    }

    fn base(debt: &Debt) -> VisibilityRequestBase {
        VisibilityRequestBase {
            namespace_id: debt.namespace_id.clone(),
            execution: WorkflowExecution {
                workflow_id: debt.workflow_id.clone(),
                run_id: debt.run_id.clone(),
            },
            task_id: debt.task_id,
            shard_id: debt.shard_id,
            ..Default::default()
        }
    }

    fn debt(run: &str, task_id: i64) -> Debt {
        Debt {
            shard_id: 1,
            namespace_id: "namespace".into(),
            workflow_id: "workflow".into(),
            run_id: run.into(),
            task_id,
            closed: false,
            ownership: "first".into(),
        }
    }

    fn deletion(run: &str, task_id: i64) -> DeleteWorkflowExecutionRequest {
        DeleteWorkflowExecutionRequest {
            workflow_id: "workflow".into(),
            run_id: run.into(),
            task_id,
            ..Default::default()
        }
    }

    fn id(run: &str) -> String {
        document_id("workflow", run)
    }

    fn start(
        debts: &Arc<Debts>,
        store: &Arc<FakeStore>,
        workflows: &Arc<Workflows>,
    ) -> JoinSet<()> {
        let mut tasks = JoinSet::new();
        let store = Arc::new(manager(store.clone(), 1_000_000));
        tasks.spawn(debts.clone().run(store, workflows.clone()));
        tasks
    }

    fn written(store: &FakeStore) -> Vec<(String, i64)> {
        let mut runs: Vec<_> = store
            .records()
            .into_iter()
            .map(|(record, _)| (record.run_id, record.task_id))
            .collect();
        runs.sort();
        runs
    }

    async fn wait(seconds: u64) {
        time::sleep(Duration::from_secs(seconds)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn only_runs_with_a_rejected_write_are_owed() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        let _tasks = start(&debts, &store, &Workflows::with(&["a", "b", "c"]));
        debts.rejected(&id("a"), 1);
        debts.rejected(&id("b"), 2);
        wait(600).await;
        assert_eq!(store.calls(), 0, "the tasks still try");
        // The mode is `off` from here on.
        debts.excluded(debt("a", 1));
        debts.excluded(debt("c", 3));
        wait(60).await;
        assert_eq!(written(&store), [("a".to_owned(), 1)]);
        // The task of the other one got through before the mode changed.
        debts.delivered(&id("b"), 2);
        debts.excluded(debt("b", 4));
        wait(60).await;
        assert_eq!(store.calls(), 1);
        assert!(debts.ledger().entries.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn the_latest_state_is_written_when_the_store_is_back() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        store.fail_with(PersistenceError::Unavailable("away".into()));
        let _tasks = start(&debts, &store, &Workflows::with(&["a"]));
        debts.rejected(&id("a"), 1);
        debts.excluded(debt("a", 1));
        wait(600).await;
        let calls = store.calls();
        assert!((10..30).contains(&calls), "{calls}");
        debts.excluded(debt("a", 5));
        debts.excluded(debt("a", 3));
        store.succeed();
        wait(61).await;
        assert_eq!(written(&store), [("a".to_owned(), 5)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_outage_costs_few_attempts_and_recovery_is_quick() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        store.fail_with(PersistenceError::Unavailable("away".into()));
        let runs: Vec<_> = (0..1000).map(|i| format!("run-{i}")).collect();
        let names: Vec<_> = runs.iter().map(String::as_str).collect();
        let _tasks = start(&debts, &store, &Workflows::with(&names));
        for (i, run) in (1..).zip(&runs) {
            debts.rejected(&id(run), i);
            debts.excluded(debt(run, i));
        }
        wait(600).await;
        assert!(store.calls() < 15 * PROBE, "{}", store.calls());
        store.succeed();
        wait(61).await;
        assert_eq!(written(&store).len(), 1000);
        assert!(debts.ledger().entries.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_deleted_run_is_not_written() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        let workflows = Workflows::with(&["deleted"]);
        for run in ["deleted", "gone"] {
            debts.rejected(&id(run), 1);
            debts.excluded(debt(run, 1));
        }
        // Its record was deleted in the primary store alone, before anything was sent.
        debts.excluded_deletion(&deletion("deleted", 2));
        let _tasks = start(&debts, &store, &workflows);
        wait(600).await;
        assert_eq!(*workflows.reads.lock().unwrap(), 1);
        assert_eq!(store.calls(), 0);
        // Nothing but a task of that run can make it owed again.
        assert_eq!(debts.ledger().owed(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_deletion_follows_a_record_that_may_arrive() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        store.fail_with(PersistenceError::Unavailable("away".into()));
        let _tasks = start(&debts, &store, &Workflows::with(&["a"]));
        debts.rejected(&id("a"), 1);
        debts.excluded(debt("a", 1));
        wait(20).await;
        assert!(store.calls() > 0);
        debts.excluded_deletion(&deletion("a", 2));
        // Neither a late record nor its late arrival replaces the deletion.
        debts.excluded(debt("a", 1));
        debts.delivered(&id("a"), 1);
        store.succeed();
        let before = store.calls();
        wait(61).await;
        assert_eq!(store.calls(), before + 1);
        assert!(store.records().is_empty() && debts.ledger().entries.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_deletion_is_owed_too() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        let _tasks = start(&debts, &store, &Workflows::with(&[]));
        debts.rejected(&id("a"), 2);
        debts.excluded_deletion(&deletion("a", 2));
        debts.excluded_deletion(&deletion("b", 3));
        wait(60).await;
        assert_eq!(store.calls(), 1);
        assert!(debts.ledger().entries.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_shard_that_moved_is_left_to_its_owner() {
        let debts = Arc::new(Debts::default());
        let store = Arc::new(FakeStore::new("secondary"));
        let workflows = Workflows::with(&["a"]);
        *workflows.lost.lock().unwrap() = true;
        let _tasks = start(&debts, &store, &workflows);
        debts.rejected(&id("a"), 1);
        debts.excluded(debt("a", 1));
        wait(60).await;
        assert_eq!(store.calls(), 0);
        assert!(debts.ledger().entries.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn the_ledger_is_bounded() {
        let debts = Debts::with_capacity(2);
        for run in ["a", "b", "c"] {
            debts.rejected(&id(run), 1);
            debts.excluded(debt(run, 1));
        }
        let ledger = debts.ledger();
        let counts = (ledger.entries.len(), ledger.owed(), ledger.forgotten);
        assert_eq!(counts, (2, 2, 1));
        drop(ledger);
        // Writes whose task never came back make room, others do not.
        let debts = Debts::with_capacity(2);
        debts.rejected(&id("a"), 1);
        debts.excluded(debt("a", 1));
        debts.rejected(&id("b"), 1);
        wait(ABANDONED.as_secs()).await;
        debts.rejected(&id("c"), 1);
        let ledger = debts.ledger();
        assert!(ledger.entries.contains_key(&id("a")) && ledger.entries.contains_key(&id("c")));
        assert_eq!((ledger.entries.len(), ledger.forgotten), (2, 0));
    }
}
