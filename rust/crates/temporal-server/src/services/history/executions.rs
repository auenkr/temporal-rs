//! Proof for delayed visibility writes that their workflow still exists and that no other owner of
//! the shard can have deleted its record. It also writes the records that a store lacks. Workflows
//! are only read.
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use temporal_common::error::ErrorKind;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_history::error::{Error, Result};
use temporal_history::shard::{ShardContext, ShardImpl, is_shard_ownership_lost};
use temporal_history::tasks::WorkflowKey;
use temporal_persistence::{
    PersistenceError, Result as Stored,
    types::{WorkflowKeyRequest, workflow_archetype_id},
};
use temporal_persistence_visibility::elasticsearch::{
    Debt, Executions, Existence, Rewrite, Run,
};
use temporal_persistence_visibility_manager::VisibilityManager;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

use super::ShardController;

/// Parallel reads. The visibility queue waits for them, but they should not displace other work.
const READS: usize = 8;

#[derive(Default)]
pub(super) struct ShardExecutions(OnceLock<Weak<ShardController>>);

impl ShardExecutions {
    /// The controller needs the visibility manager, and so is created later.
    pub fn follow(&self, controller: &Arc<ShardController>) {
        let _ = self.0.set(Arc::downgrade(controller));
    }

    fn shard(&self, shard_id: i32) -> Option<Arc<ShardImpl>> {
        self.0.get()?.upgrade()?.loaded(shard_id)
    }
}

/// Whether the answer may be another one later.
fn is_passing(error: &Error) -> bool {
    match error {
        Error::Service(_) => !is_shard_ownership_lost(error),
        Error::Persistence(error) => matches!(
            error,
            PersistenceError::Unavailable(_)
                | PersistenceError::Timeout(_)
                | PersistenceError::DeadlineExceeded(_)
                | PersistenceError::ResourceExhausted { .. }
        ),
        _ => false,
    }
}

fn answer<T>(result: Result<T>) -> Existence {
    match result {
        Ok(_) => Existence::Proven,
        Err(error) if is_passing(&error) => Existence::Unknown,
        Err(_) => Existence::Unproven,
    }
}

/// A workflow that is gone needs no record. Any other failure may pass.
fn rewritten(result: Result<bool>) -> Stored<Rewrite> {
    match result {
        Ok(true) => Ok(Rewrite::Written),
        Ok(false) | Err(Error::Persistence(PersistenceError::NotFound(_))) => Ok(Rewrite::Outdated),
        Err(Error::Service(error)) if matches!(error.kind(), ErrorKind::NotFound(_)) => {
            Ok(Rewrite::Outdated)
        }
        Err(error) if is_shard_ownership_lost(&error) => Ok(Rewrite::Lost),
        Err(Error::Persistence(error)) => Err(error),
        Err(error) => Err(PersistenceError::Unavailable(error.to_string())),
    }
}

/// Both must hold. `exists` was read first, so the shard had no other owner then either.
fn join(exists: Existence, owned: Existence) -> Existence {
    match (exists, owned) {
        (Existence::Proven, owned) => owned,
        (exists, _) => exists,
    }
}

/// Runs the jobs, a few at a time. Those that do not end in time have no answer.
async fn answers<F>(jobs: Vec<F>, deadline: Instant) -> Vec<Existence>
where
    F: Future<Output = Existence> + Send + 'static,
{
    let mut answers = vec![Existence::Unknown; jobs.len()];
    let mut jobs = jobs.into_iter().enumerate();
    let mut running = JoinSet::new();
    loop {
        while running.len() < READS
            && let Some((i, job)) = jobs.next()
        {
            let caller = CallerInfo::system(caller_type::PREEMPTABLE);
            running.spawn(async move { (i, scope::with_caller(caller, job).await) });
        }
        match timeout_at(deadline, running.join_next()).await {
            Ok(Some(Ok((i, answer)))) => answers[i] = answer,
            Ok(Some(Err(error))) => tracing::error!(%error, "Reading a workflow failed"),
            Ok(None) | Err(_) => return answers,
        }
    }
}

#[async_trait]
impl Executions for ShardExecutions {
    fn ownership(&self, shard_id: i32) -> Option<String> {
        // Each time that a shard is loaded, its owner has a new name. Later range IDs of the same one
        // follow each other without another owner in between, or the shard closes.
        self.shard(shard_id).map(|shard| shard.owner().to_owned())
    }

    async fn existence(&self, runs: &[Run], deadline: Instant) -> Vec<Existence> {
        let mut shards = HashMap::new();
        for run in runs {
            let shard = || self.shard(run.shard_id);
            shards.entry(run.shard_id).or_insert_with(shard);
        }
        let reads = runs.iter().map(|run| {
            let shard = shards[&run.shard_id].clone();
            let shard = shard.filter(|shard| shard.owner() == run.ownership);
            let request = WorkflowKeyRequest {
                shard_id: run.shard_id,
                namespace_id: run.namespace_id.clone(),
                workflow_id: run.workflow_id.clone(),
                run_id: run.run_id.clone(),
                archetype_id: workflow_archetype_id(),
            };
            async move {
                match shard {
                    Some(shard) => answer(shard.get_workflow_execution(request).await),
                    None => Existence::Unproven,
                }
            }
        });
        // Leave time for the second step, or nothing would be proven.
        let now = Instant::now();
        let limit = now + deadline.saturating_duration_since(now) * 2 / 3;
        let exists = answers(reads.collect(), limit).await;

        // A shard can be lost without notice. So ask the database.
        let (ids, owners): (Vec<_>, Vec<_>) = shards.into_iter().unzip();
        let checks = owners.into_iter().map(|shard| async move {
            match shard {
                Some(shard) => answer(shard.assert_ownership().await),
                None => Existence::Unproven,
            }
        });
        let owned = answers(checks.collect(), deadline).await;
        let owned: HashMap<_, _> = ids.into_iter().zip(owned).collect();
        let pairs = exists.into_iter().zip(runs);
        pairs
            .map(|(exists, run)| join(exists, owned[&run.shard_id]))
            .collect()
    }

    async fn rewrite(&self, debt: &Debt, store: &dyn VisibilityManager) -> Stored<Rewrite> {
        let shard = self.shard(debt.shard_id);
        let Some(shard) = shard.filter(|shard| shard.owner() == debt.ownership) else {
            return Ok(Rewrite::Lost);
        };
        let key = WorkflowKey {
            namespace_id: debt.namespace_id.clone(),
            workflow_id: debt.workflow_id.clone(),
            run_id: debt.run_id.clone(),
        };
        let write = async {
            let engine = shard.engine().await?;
            let Some(api) = engine.workflows() else {
                return Err(Error::unavailable("no workflow engine"));
            };
            api.rewrite_visibility(key, debt.task_id, debt.closed, store)
                .await
        };
        let caller = CallerInfo::system(caller_type::PREEMPTABLE);
        rewritten(scope::with_caller(caller, write).await)
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::error::ServiceError;

    use super::*;

    #[test]
    fn only_passing_errors_are_asked_again() {
        let lost = PersistenceError::ShardOwnershipLost {
            shard_id: 1,
            msg: String::new(),
        };
        for (error, expected) in [
            (
                PersistenceError::Unavailable(String::new()),
                Existence::Unknown,
            ),
            (PersistenceError::Timeout(String::new()), Existence::Unknown),
            (
                PersistenceError::NotFound(String::new()),
                Existence::Unproven,
            ),
            (
                PersistenceError::Deserialization(String::new()),
                Existence::Unproven,
            ),
            (lost, Existence::Unproven),
        ] {
            assert_eq!(answer::<()>(Err(error.into())), expected);
        }
        let status = ServiceError::unavailable("shard status unknown");
        assert_eq!(answer::<()>(Err(status.into())), Existence::Unknown);
        let lost = ServiceError::shard_ownership_lost("other", "this");
        assert_eq!(answer::<()>(Err(lost.into())), Existence::Unproven);
    }

    #[test]
    fn a_record_is_owed_until_it_is_written_or_needless() {
        let lost = ServiceError::shard_ownership_lost("other", "this");
        for (result, expected) in [
            (Ok(true), Rewrite::Written),
            (Ok(false), Rewrite::Outdated),
            (Err(Error::not_found("workflow")), Rewrite::Outdated),
            (
                Err(PersistenceError::NotFound(String::new()).into()),
                Rewrite::Outdated,
            ),
            (Err(lost.into()), Rewrite::Lost),
        ] {
            assert_eq!(rewritten(result), Ok(expected));
        }
        for error in [
            PersistenceError::Timeout(String::new()).into(),
            Error::internal("other"),
        ] {
            assert!(rewritten(Err(error)).is_err());
        }
    }

    #[test]
    fn a_workflow_that_exists_proves_nothing_without_the_shard() {
        use Existence::{Proven, Unknown, Unproven};
        for owned in [Proven, Unproven, Unknown] {
            assert_eq!(join(Proven, owned), owned);
            assert_eq!(join(Unproven, owned), Unproven);
            assert_eq!(join(Unknown, owned), Unknown);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn late_answers_are_unknown() {
        let job = |seconds| async move {
            tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
            Existence::Proven
        };
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let found = answers((0..20).map(|i| job(i % 2 * 60)).collect(), deadline).await;
        let proven = found.iter().filter(|a| **a == Existence::Proven).count();
        assert!((4..=10).contains(&proven), "{proven}");
        assert!(Instant::now() >= deadline);
    }
}
