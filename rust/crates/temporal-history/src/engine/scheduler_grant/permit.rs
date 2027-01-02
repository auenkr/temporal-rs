//! Durable permission to send a start that no owner can have sent before.
//!
//! Every owner commits attempt 1 before it sends a start. A record that still
//! has attempt 0 or -1 therefore proves that the start was never sent. The
//! owner that readies such a start records this before its own commit, and uses
//! the permit up in a transaction before the only call. Once it is used, or if
//! another owner may have held the shard in between, the start is ambiguous
//! again: history can still prove its run, but nothing may send it.
//!
//! A permit is settled once its outcome is known: the exact run, or that the
//! call created nothing. Until then it blocks a planned handoff.
//!
//! The permit and the schedule are separate commits. If the second one fails,
//! the schedule still shows that the start was never readied, and the next
//! owner that readies it renews the unused permit. If another owner has handled
//! the start instead, [`recover`] closes the permit.
use super::postgres::{connect, lock_source, unavailable};
use super::*;
use crate::engine::scheduler::write_marker;
use ring::digest;
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use temporal_proto::temporal::server::api::schedule::v1::BufferedStart;

/// Schedules that need a permit for every start.
const PREFIX: &str = "chain-buffer-fresh-";
/// Their process is lost after the permit is used and before the call.
const LOST_PREFIX: &str = "chain-buffer-fresh-issued-";

/// Their schedule commit fails at the point that follows, if this is opted into.
const COMMIT_PREFIX: &str = "chain-buffer-fresh-commit-";

/// Opt-in. Without it these schedules send their starts unchecked.
pub(super) fn enabled() -> bool {
    std::env::var("EVALS_SCHEDULER_PERMIT").as_deref() == Ok("1")
}

pub(in crate::engine) fn required(key: &WorkflowKey) -> bool {
    key.workflow_id.starts_with(PREFIX) && enabled()
}

pub(in crate::engine) fn lost_before_call(key: &WorkflowKey) -> bool {
    required(key) && key.workflow_id.starts_with(LOST_PREFIX)
}

fn breaks_at(id: &str, point: &str) -> bool {
    id.strip_prefix(COMMIT_PREFIX)
        .and_then(|rest| rest.strip_prefix(point))
        .is_some_and(|rest| rest.starts_with('-'))
}

/// Whether this process has to fail the schedule commit at this point.
pub(in crate::engine) fn breaks(key: &WorkflowKey, point: &str) -> bool {
    let breaks = required(key)
        && breaks_at(&key.workflow_id, point)
        && std::env::var("EVALS_FAIL_SCHEDULER_COMMIT").as_deref() == Ok("1");
    if breaks {
        write_marker(
            std::io::stderr(),
            format_args!("scheduler commit failed {point} {}", key.workflow_id),
        );
    }
    breaks
}

/// Fixture fault. Advances the stored record version after the permit was
/// written, so that the schedule commit that follows fails in the database.
pub(in crate::engine) async fn break_commit(
    key: &WorkflowKey,
    shard: i32,
    version: i64,
    point: &str,
) -> Result<()> {
    if !breaks(key, point) {
        return Ok(());
    }
    let changed = sqlx::query(
        "UPDATE executions SET db_record_version=db_record_version+1
         WHERE shard_id=$1 AND namespace_id=uuid_send($2::text::uuid) AND workflow_id=$3
             AND run_id=uuid_send($4::text::uuid) AND db_record_version=$5",
    )
    .bind(shard)
    .bind(&key.namespace_id)
    .bind(&key.workflow_id)
    .bind(&key.run_id)
    .bind(version)
    .execute(&mut connect().await?)
    .await
    .map_err(unavailable)?
    .rows_affected();
    if changed == 1 {
        Ok(())
    } else {
        Err(Error::unavailable("scheduler source changed"))
    }
}

fn sendable(start: &BufferedStart) -> bool {
    start.attempt > 0 && start.run_id.is_empty() && start.completed.is_none()
}

/// The starts that this transaction makes sendable for the first time. A start
/// that is new to the record must be manual, because only those have a random
/// request ID. The ID of an automatic start could have been used before.
fn readied<'a>(before: &[BufferedStart], after: &'a [BufferedStart]) -> Vec<&'a BufferedStart> {
    let never_sent = |start: &BufferedStart| {
        let mut same = before.iter().filter(|b| b.request_id == start.request_id);
        match (same.next(), same.next()) {
            (None, _) => start.manual,
            (Some(b), None) => {
                b.attempt <= 0
                    && b.run_id.is_empty()
                    && b.completed.is_none()
                    && b.workflow_id == start.workflow_id
            }
            _ => false,
        }
    };
    after
        .iter()
        .filter(|start| {
            start.attempt == 1
                && !start.request_id.is_empty()
                && sendable(start)
                && never_sent(start)
        })
        .collect()
}

/// The persisted starts of a schedule, as loaded for a transaction.
pub(in crate::engine) struct Before {
    key: WorkflowKey,
    shard: i32,
    range: i64,
    version: i64,
    starts: Vec<BufferedStart>,
}

impl Before {
    /// Call this before the transaction changes the state.
    pub(in crate::engine) fn load(
        state: &MutableState,
        shard: &dyn ShardContext,
    ) -> Result<Option<Self>> {
        let key = state.workflow_key();
        if !required(&key) {
            return Ok(None);
        }
        let invoker = state.scheduler_invoker_state()?;
        Ok(Some(Self {
            shard: shard.shard_id(),
            range: shard.range_id(),
            version: state.update_condition().1,
            starts: invoker.buffered_starts.clone(),
            key,
        }))
    }

    /// Call this after the change and before it is persisted.
    pub(in crate::engine) fn compare(mut self, state: &MutableState) -> Result<Self> {
        let invoker = state.scheduler_invoker_state()?;
        self.starts = readied(&self.starts, &invoker.buffered_starts)
            .into_iter()
            .cloned()
            .collect();
        Ok(self)
    }

    /// Records the permits. If the commit fails afterwards, the record still
    /// has the old attempt, and only an owner that follows directly can use
    /// the permit without readying the start again.
    pub(in crate::engine) async fn witness(self) -> Result<()> {
        if self.starts.is_empty() {
            return Ok(());
        }
        let mut db = connect().await?;
        let mut tx = db.begin().await.map_err(unavailable)?;
        let run = self.key.run_id.as_str();
        if !lock_source(
            &mut tx,
            &self.key,
            self.shard,
            self.range,
            self.version,
            run,
        )
        .await?
        {
            return Err(Error::unavailable("scheduler source changed"));
        }
        for start in &self.starts {
            let written = sqlx::query(
                "INSERT INTO eval_scheduler_permit AS p
                 (namespace_id, schedule_id, schedule_run, request_id, target_id,
                  source_shard, source_range, source_version, state)
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'fresh')
                 ON CONFLICT (namespace_id, schedule_id, schedule_run, request_id) DO UPDATE
                 SET source_range=EXCLUDED.source_range, source_version=EXCLUDED.source_version
                 WHERE p.state='fresh' AND p.target_id=EXCLUDED.target_id
                     AND p.source_shard=EXCLUDED.source_shard
                     AND p.source_range<=EXCLUDED.source_range
                     AND p.source_version<=EXCLUDED.source_version",
            )
            .bind(&self.key.namespace_id)
            .bind(&self.key.workflow_id)
            .bind(&self.key.run_id)
            .bind(&start.request_id)
            .bind(&start.workflow_id)
            .bind(self.shard)
            .bind(self.range)
            .bind(self.version)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
            // A used permit is never renewed.
            if written.rows_affected() != 1 {
                return Err(Error::unavailable("scheduler permit was already used"));
            }
        }
        tx.commit().await.map_err(unavailable)?;
        for start in &self.starts {
            write_marker(
                std::io::stderr(),
                format_args!(
                    "scheduler permit fresh {} {} {}",
                    start.request_id, self.range, self.version
                ),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::engine) enum Decision {
    /// Exactly this caller may send the start, once.
    Send,
    /// The start may have been sent. Only history can tell.
    Reconcile,
    /// The only call created nothing. The start still has to be dropped.
    Drop,
    /// Nothing shows that the start was never sent.
    Refuse(&'static str),
}

/// The persisted source of one start, as read for this delivery.
pub(in crate::engine) struct Source<'a> {
    pub shard: i32,
    pub key: &'a WorkflowKey,
    pub range: i64,
    pub version: i64,
    pub generation: String,
    pub request: &'a StartWorkflowExecutionRequest,
}

#[derive(Clone)]
struct Permit {
    target_id: String,
    source_shard: i32,
    source_range: i64,
    source_version: i64,
    state: String,
    request_digest: Option<Vec<u8>>,
    target_run: Option<String>,
    issued_range: Option<i64>,
}

type Row = (
    String,
    i32,
    i64,
    i64,
    String,
    Option<Vec<u8>>,
    Option<String>,
    Option<i64>,
);

impl From<Row> for Permit {
    fn from(row: Row) -> Self {
        let (
            target_id,
            source_shard,
            source_range,
            source_version,
            state,
            request_digest,
            target_run,
            issued_range,
        ) = row;
        Self {
            target_id,
            source_shard,
            source_range,
            source_version,
            state,
            request_digest,
            target_run,
            issued_range,
        }
    }
}

fn decide(permit: Option<&Permit>, source: &Source<'_>, digest: &[u8]) -> Decision {
    let Some(permit) = permit else {
        return Decision::Refuse("unwitnessed");
    };
    if permit.target_id != source.request.workflow_id
        || permit.source_shard != source.shard
        // The commit that readied the start made a later version.
        || permit.source_version >= source.version
    {
        return Decision::Refuse("changed");
    }
    match permit.state.as_str() {
        "issued" if permit.request_digest.as_deref() == Some(digest) => Decision::Reconcile,
        // The outcome is known, but the schedule does not have it yet.
        "settled" if permit.target_run.is_some() => Decision::Reconcile,
        "settled" if permit.request_digest.as_deref() == Some(digest) => {
            // The ID may be free by now, and an owner in between may have sent
            // the start again.
            match permit.issued_range {
                Some(last) if (0..=1).contains(&(source.range - last)) => Decision::Drop,
                _ => Decision::Refuse("gap"),
            }
        }
        // Each owner raises the range. With none skipped, the witness was this
        // owner or the one before it, and neither sends without the permit.
        "fresh" if source.range - permit.source_range > 1 => Decision::Refuse("gap"),
        "fresh" if source.range >= permit.source_range => Decision::Send,
        _ => Decision::Refuse("changed"),
    }
}

impl Source<'_> {
    async fn lock(&self, db: &mut PgConnection) -> Result<bool> {
        let run = self.key.run_id.as_str();
        // Neither an older owner nor an older record may use the permit.
        let other = uuid::Uuid::new_v4().to_string();
        for (range, version, run) in [
            (self.range - 1, self.version, run),
            (self.range, self.version - 1, run),
            (self.range, self.version, other.as_str()),
        ] {
            if lock_source(db, self.key, self.shard, range, version, run).await? {
                return Err(Error::internal("stale scheduler source accepted"));
            }
        }
        lock_source(db, self.key, self.shard, self.range, self.version, run).await
    }

    async fn use_up(&self, db: &mut PgConnection, digest: &[u8]) -> Result<u64> {
        Ok(sqlx::query(
            "UPDATE eval_scheduler_permit
             SET state='issued', issued_range=$5, issued_version=$6, generation=$7,
                 request_digest=$8
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4
                 AND state='fresh'",
        )
        .bind(&self.key.namespace_id)
        .bind(&self.key.workflow_id)
        .bind(&self.key.run_id)
        .bind(&self.request.request_id)
        .bind(self.range)
        .bind(self.version)
        .bind(&self.generation)
        .bind(digest)
        .execute(db)
        .await
        .map_err(unavailable)?
        .rows_affected())
    }

    /// Uses the permit up, if there is one. This is durable before the call, so
    /// a process lost in between leaves an ambiguous start and not a second call.
    pub(in crate::engine) async fn issue(&self) -> Result<Decision> {
        let digest = digest::digest(&digest::SHA256, &self.request.encode_to_vec());
        let digest = digest.as_ref();
        let mut db = connect().await?;
        let mut tx = db.begin().await.map_err(unavailable)?;
        if !self.lock(&mut tx).await? {
            return Err(Error::unavailable("scheduler source changed"));
        }
        let row: Option<Row> = sqlx::query_as(
            "SELECT target_id, source_shard, source_range, source_version, state, request_digest,
                    target_run, issued_range
             FROM eval_scheduler_permit
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4
             FOR UPDATE",
        )
        .bind(&self.key.namespace_id)
        .bind(&self.key.workflow_id)
        .bind(&self.key.run_id)
        .bind(&self.request.request_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let decision = decide(row.map(Permit::from).as_ref(), self, digest);
        if decision == Decision::Send {
            // The second update is the control for a repeated delivery.
            let first = self.use_up(&mut tx, digest).await?;
            if first != 1 || self.use_up(&mut tx, digest).await? != 0 {
                return Err(Error::internal("scheduler permit used twice"));
            }
        }
        if decision == Decision::Drop {
            // Lets the next owner repeat the drop if this one fails as well.
            sqlx::query(
                "UPDATE eval_scheduler_permit SET issued_range=$5
                 WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4",
            )
            .bind(&self.key.namespace_id)
            .bind(&self.key.workflow_id)
            .bind(&self.key.run_id)
            .bind(&self.request.request_id)
            .bind(self.range)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        }
        tx.commit().await.map_err(unavailable)?;
        match decision {
            Decision::Send => self.report("issued", &self.generation),
            Decision::Reconcile | Decision::Drop => {}
            Decision::Refuse(reason) => self.report("refused", reason),
        }
        Ok(decision)
    }

    fn report(&self, event: &str, detail: &str) {
        write_marker(
            std::io::stderr(),
            format_args!(
                "scheduler permit {event} {} {detail} {}",
                self.request.request_id, self.range
            ),
        );
    }
}

/// Stores the outcome of a start before the schedule records it. This is a fact
/// about a single call or a proven run, so it does not depend on who owns the
/// shard. Without a run, the call created nothing. A start that another owner
/// sent may have no permit, and is accepted only if history has proven it. The
/// same goes for a run that another owner created after the call of this permit
/// had created nothing.
pub(in crate::engine) async fn settle(
    key: &WorkflowKey,
    request: &str,
    run: Option<&str>,
    proven: bool,
) -> Result<()> {
    let mut db = connect().await?;
    let mut tx = db.begin().await.map_err(unavailable)?;
    let settled = sqlx::query(
        "UPDATE eval_scheduler_permit SET state='settled', target_run=$5::text
         WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4
             AND (state='issued' OR (state='fresh' AND $6)
                 OR (state='settled' AND (target_run IS NOT DISTINCT FROM $5::text
                     OR (target_run IS NULL AND $6))))",
    )
    .bind(&key.namespace_id)
    .bind(&key.workflow_id)
    .bind(&key.run_id)
    .bind(request)
    .bind(run)
    .bind(proven)
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?
    .rows_affected();
    if settled == 0 {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM eval_scheduler_permit
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4)",
        )
        .bind(&key.namespace_id)
        .bind(&key.workflow_id)
        .bind(&key.run_id)
        .bind(request)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        if exists || !proven {
            return Err(Error::internal("scheduler permit has another outcome"));
        }
    }
    tx.commit().await.map_err(unavailable)?;
    write_marker(
        std::io::stderr(),
        format_args!(
            "scheduler permit settled {request} {} {settled}",
            run.unwrap_or("-")
        ),
    );
    Ok(())
}

/// What became of a start whose permit was never used. None keeps it blocked.
#[derive(Debug, PartialEq)]
enum Obsolete<'a> {
    /// Another owner sent it, and the schedule has its run.
    Recorded(&'a str),
    /// The schedule no longer has it, so nobody will send it.
    Gone,
}

fn obsolete<'a>(
    starts: &'a [BufferedStart],
    request: &str,
    witnessed: i64,
    version: i64,
) -> Option<Obsolete<'a>> {
    // The commit that the permit was written for needs the witnessed version.
    // Once the record has a later one, that commit can no longer succeed late.
    if witnessed >= version {
        return None;
    }
    let mut same = starts.iter().filter(|start| start.request_id == request);
    match (same.next(), same.next()) {
        (None, _) => Some(Obsolete::Gone),
        (Some(start), None) if !start.run_id.is_empty() => Some(Obsolete::Recorded(&start.run_id)),
        _ => None,
    }
}

/// Closes unused permits that another owner has made obsolete. The caller holds
/// the lock on the source that `starts` was read from. A used permit stays open,
/// because its call may have created another run than the recorded one.
pub(super) async fn recover(
    db: &mut PgConnection,
    key: &WorkflowKey,
    version: i64,
    starts: &[BufferedStart],
) -> Result<Vec<(String, Option<String>)>> {
    let fresh: Vec<(String, i64)> = sqlx::query_as(
        "SELECT request_id, source_version FROM eval_scheduler_permit
         WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND state='fresh'
         FOR UPDATE",
    )
    .bind(&key.namespace_id)
    .bind(&key.workflow_id)
    .bind(&key.run_id)
    .fetch_all(&mut *db)
    .await
    .map_err(unavailable)?;
    let mut recovered = Vec::new();
    for (request, witnessed) in fresh {
        let (state, run) = match obsolete(starts, &request, witnessed, version) {
            Some(Obsolete::Recorded(run)) => ("settled", Some(run)),
            Some(Obsolete::Gone) => ("retired", None),
            None => continue,
        };
        sqlx::query(
            "UPDATE eval_scheduler_permit SET state=$5, target_run=$6
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4",
        )
        .bind(&key.namespace_id)
        .bind(&key.workflow_id)
        .bind(&key.run_id)
        .bind(&request)
        .bind(state)
        .bind(run)
        .execute(&mut *db)
        .await
        .map_err(unavailable)?;
        recovered.push((request, run.map(str::to_owned)));
    }
    Ok(recovered)
}

/// Call this once the recovery is committed.
pub(super) fn report_recovered(recovered: &[(String, Option<String>)], version: i64) {
    for (request, run) in recovered {
        write_marker(
            std::io::stderr(),
            format_args!(
                "scheduler permit recovered {request} {} {version}",
                run.as_deref().unwrap_or("-")
            ),
        );
    }
}

/// The run that every permit of one schedule run requires. An open permit allows
/// none. A call that created nothing says nothing about the runs of others.
pub(super) async fn outcomes(
    db: &mut PgConnection,
    key: &WorkflowKey,
) -> Result<Vec<(String, Option<String>)>> {
    sqlx::query_as(
        "SELECT request_id, target_run FROM eval_scheduler_permit
         WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3
             AND (target_run IS NOT NULL OR state IN ('fresh','issued'))",
    )
    .bind(&key.namespace_id)
    .bind(&key.workflow_id)
    .bind(&key.run_id)
    .fetch_all(db)
    .await
    .map_err(unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::schedule::v1::CompletedResult;

    fn start(request: &str, attempt: i64) -> BufferedStart {
        BufferedStart {
            request_id: request.into(),
            workflow_id: format!("target-{request}"),
            manual: true,
            attempt,
            ..Default::default()
        }
    }

    fn ids(before: &[BufferedStart], after: &[BufferedStart]) -> Vec<String> {
        readied(before, after)
            .into_iter()
            .map(|start| start.request_id.clone())
            .collect()
    }

    #[test]
    fn only_a_start_without_an_attempt_was_never_sent() {
        let after = [start("a", 1)];
        for attempt in [-1, 0] {
            assert_eq!(ids(&[start("a", attempt)], &after), ["a"]);
        }
        // Committed by an earlier owner, which may have sent it.
        for attempt in [1, 2] {
            assert!(ids(&[start("a", attempt)], &after).is_empty());
        }
        // Still waiting, already retried, or already known.
        assert!(ids(&[start("a", 0)], &[start("a", -1)]).is_empty());
        assert!(ids(&[start("a", 0)], &[start("a", 2)]).is_empty());
        let mut recorded = start("a", 1);
        recorded.run_id = "run".into();
        assert!(ids(&[start("a", 0)], &[recorded]).is_empty());
        let mut closed = start("a", 1);
        closed.completed = Some(CompletedResult::default());
        assert!(ids(&[start("a", 0)], &[closed]).is_empty());
        // The record belongs to another target, or is not unique.
        let mut moved = start("a", 0);
        moved.workflow_id = "other".into();
        assert!(ids(&[moved], &after).is_empty());
        assert!(ids(&[start("a", 0), start("a", 0)], &after).is_empty());
    }

    #[test]
    fn a_new_start_needs_a_random_request_id() {
        assert_eq!(
            ids(&[start("a", 1)], &[start("a", 1), start("b", 1)]),
            ["b"]
        );
        let mut automatic = start("b", 1);
        automatic.manual = false;
        assert!(ids(&[], &[automatic]).is_empty());
        assert!(ids(&[], &[start("", 1)]).is_empty());
    }

    #[test]
    fn a_permit_is_used_once_by_its_own_or_the_next_owner() {
        let key = WorkflowKey::new("namespace", "schedule", "run");
        let request = StartWorkflowExecutionRequest {
            workflow_id: "target".into(),
            ..Default::default()
        };
        let source = |range, version| Source {
            shard: 3,
            key: &key,
            range,
            version,
            generation: "0-1-1-9".into(),
            request: &request,
        };
        let fresh = Permit {
            target_id: "target".into(),
            source_shard: 3,
            source_range: 7,
            source_version: 4,
            state: "fresh".into(),
            request_digest: None,
            target_run: None,
            issued_range: None,
        };
        let ask = |permit: &Permit, range, version| {
            decide(Some(permit), &source(range, version), b"digest")
        };
        assert_eq!(
            decide(None, &source(7, 5), b"digest"),
            Decision::Refuse("unwitnessed")
        );
        assert_eq!(ask(&fresh, 7, 5), Decision::Send);
        assert_eq!(ask(&fresh, 8, 9), Decision::Send);
        // Another owner may have sent it, or this one is not the newest.
        assert_eq!(ask(&fresh, 9, 9), Decision::Refuse("gap"));
        assert_eq!(ask(&fresh, 6, 5), Decision::Refuse("changed"));
        // The transaction that readied the start was not committed.
        assert_eq!(ask(&fresh, 7, 4), Decision::Refuse("changed"));
        let edits: [fn(&mut Permit); 2] = [|p| p.target_id.push('x'), |p| p.source_shard = 4];
        for edit in edits {
            let mut other = fresh.clone();
            edit(&mut other);
            assert_eq!(ask(&other, 7, 5), Decision::Refuse("changed"));
        }

        let mut issued = fresh.clone();
        issued.state = "issued".into();
        issued.request_digest = Some(b"digest".to_vec());
        for range in [7, 8, 20] {
            assert_eq!(ask(&issued, range, 5), Decision::Reconcile);
        }
        // A settled permit never sends either.
        let mut settled = issued.clone();
        settled.state = "settled".into();
        settled.issued_range = Some(7);
        assert_eq!(ask(&settled, 7, 5), Decision::Drop);
        assert_eq!(ask(&settled, 8, 5), Decision::Drop);
        // Another owner may have sent it after the ID became free.
        assert_eq!(ask(&settled, 9, 5), Decision::Refuse("gap"));
        assert_eq!(ask(&settled, 6, 5), Decision::Refuse("gap"));
        settled.target_run = Some("run".into());
        assert_eq!(ask(&settled, 20, 5), Decision::Reconcile);
        // History proved a start that this owner could not send.
        settled.request_digest = None;
        assert_eq!(ask(&settled, 20, 5), Decision::Reconcile);

        issued.request_digest = Some(b"other".to_vec());
        assert_eq!(ask(&issued, 7, 5), Decision::Refuse("changed"));
        issued.state = "settled".into();
        assert_eq!(ask(&issued, 7, 5), Decision::Refuse("changed"));
    }

    #[test]
    fn unused_permits_become_obsolete() {
        let pending = [start("a", 1), start("b", -1)];
        let recorded = [BufferedStart {
            run_id: "run".into(),
            ..start("a", 1)
        }];
        // Neither a waiting start nor one that may have been sent is settled.
        assert_eq!(obsolete(&pending, "a", 4, 5), None);
        assert_eq!(obsolete(&pending, "b", 4, 5), None);
        assert_eq!(obsolete(&pending, "c", 4, 5), Some(Obsolete::Gone));
        let run = Some(Obsolete::Recorded("run"));
        assert_eq!(obsolete(&recorded, "a", 4, 5), run);
        // The commit of the permit could still succeed.
        assert_eq!(obsolete(&pending, "c", 5, 5), None);
        assert_eq!(obsolete(&recorded, "a", 5, 5), None);
        let twice = [recorded[0].clone(), recorded[0].clone()];
        assert_eq!(obsolete(&twice, "a", 4, 5), None);
    }

    #[test]
    fn commits_fail_at_one_point() {
        let id = "chain-buffer-fresh-commit-ready-go-1";
        assert!(breaks_at(id, "ready"));
        assert!(!breaks_at(id, "readied") && !breaks_at(id, "drop"));
        assert!(!breaks_at("chain-buffer-fresh-ready-1", "ready"));
    }
}
