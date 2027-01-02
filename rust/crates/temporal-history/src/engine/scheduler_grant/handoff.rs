//! Durable record of starts that an earlier owner may have sent, and the check
//! that has to pass before another owner takes over.
//!
//! A start that history cannot prove stays unresolved until somebody names the
//! exact run. That run is verified again here, from live history or from a copy
//! exported before it was deleted. Nothing in this file sends a start.
use super::history::{
    Proof, receipt, registered_start, registration, target_lookup, terminal_outcome,
};
use super::postgres::{connect, lock_source, unavailable};
use super::*;
use crate::engine::scheduler::write_marker;
use ring::digest;
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use temporal_common::error::ErrorKind;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::api::enums::v1::{ContinueAsNewInitiator, WorkflowExecutionStatus};
use temporal_proto::temporal::api::history::v1::{History, history_event::Attributes};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;
use temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion;
use temporal_proto::temporal::server::api::schedule::v1::{BufferedStart, CompletedResult};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    DescribeScheduleRequest, DescribeScheduleResponse,
};
use tonic::{Request, Response, Status};

const HEADER: &str = "eval-scheduler-handoff";
const MAX_EXPORT: usize = 8 * 1024 * 1024;
const MAX_EVENTS: usize = 1024;

type Verdict<T> = std::result::Result<T, &'static str>;

pub(in crate::engine) fn enabled() -> bool {
    std::env::var("EVALS_SCHEDULER_RECONCILE").as_deref() == Ok("1")
}

/// Identifies one scheduling decision of the source, and the task carrying it.
pub(in crate::engine) fn generation(queued: &crate::tasks::Chasm, transfer: i64) -> String {
    let info = &queued.info;
    let (version, count) = info
        .task_versioned_transition
        .as_ref()
        .map_or((0, 0), |at| {
            (at.namespace_failover_version, at.transition_count)
        });
    let offset = info.task_versioned_transition_offset;
    format!("{version}-{count}-{offset}-{transfer}")
}

/// The persisted source of one start, as read before the target was looked up.
pub(in crate::engine) struct Source<'a> {
    pub shard: &'a dyn ShardContext,
    pub key: &'a WorkflowKey,
    pub range: i64,
    pub version: i64,
    pub generation: String,
    pub request: &'a StartWorkflowExecutionRequest,
    /// The result delivered before the run ID was known.
    pub completed: Option<&'a CompletedResult>,
}

/// The run named by an operator. The export is only used once it is gone.
#[derive(Clone, Debug, Default, PartialEq)]
struct Evidence {
    run: Option<String>,
    export: Option<Vec<u8>>,
}

type Stored = (
    String,
    Vec<u8>,
    String,
    i64,
    i64,
    Option<String>,
    Option<Vec<u8>>,
);

impl Source<'_> {
    fn digest(&self) -> Vec<u8> {
        digest::digest(&digest::SHA256, &self.request.encode_to_vec())
            .as_ref()
            .to_vec()
    }

    async fn lock(&self, db: &mut PgConnection) -> Result<()> {
        let shard = self.shard.shard_id();
        let run = self.key.run_id.as_str();
        if lock_source(db, self.key, shard, self.range, self.version, run).await? {
            return Ok(());
        }
        Err(Error::unavailable("scheduler source changed"))
    }

    // Create or refresh the record. An unresolved record is committed before
    // anything is concluded from evidence.
    async fn open(&self, reason: &str) -> Result<Evidence> {
        let mut db = connect().await?;
        let mut tx = db.begin().await.map_err(unavailable)?;
        self.lock(&mut tx).await?;
        let digest = self.digest();
        sqlx::query(
            "INSERT INTO eval_scheduler_reconciliation
             (namespace_id, schedule_id, schedule_run, request_id, source_shard, source_range,
              source_version, generation, request_digest, target_id, reason, state)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'unresolved') ON CONFLICT DO NOTHING",
        )
        .bind(&self.key.namespace_id)
        .bind(&self.key.workflow_id)
        .bind(&self.key.run_id)
        .bind(&self.request.request_id)
        .bind(self.shard.shard_id())
        .bind(self.range)
        .bind(self.version)
        .bind(&self.generation)
        .bind(&digest)
        .bind(&self.request.workflow_id)
        .bind(reason)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        let (target, stored, generation, range, version, run, export): Stored = sqlx::query_as(
            "SELECT target_id, request_digest, generation, source_range, source_version,
                    evidence_run, evidence
             FROM eval_scheduler_reconciliation
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4
             FOR UPDATE",
        )
        .bind(&self.key.namespace_id)
        .bind(&self.key.workflow_id)
        .bind(&self.key.run_id)
        .bind(&self.request.request_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        if target != self.request.workflow_id
            || stored != digest
            || range > self.range
            || version > self.version
        {
            return Err(Error::invalid_argument(
                "scheduler reconciliation record mismatch",
            ));
        }
        // Evidence was given for one decision. A later one needs its own.
        let reopened = generation != self.generation;
        sqlx::query(
            "UPDATE eval_scheduler_reconciliation
             SET source_range=$5, source_version=$6, generation=$7, reason=$8,
                 state=CASE WHEN $9 THEN 'unresolved' ELSE state END,
                 target_run=CASE WHEN $9 THEN NULL ELSE target_run END,
                 evidence_run=CASE WHEN $9 THEN NULL ELSE evidence_run END,
                 evidence=CASE WHEN $9 THEN NULL ELSE evidence END
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4",
        )
        .bind(&self.key.namespace_id)
        .bind(&self.key.workflow_id)
        .bind(&self.key.run_id)
        .bind(&self.request.request_id)
        .bind(self.range)
        .bind(self.version)
        .bind(&self.generation)
        .bind(reason)
        .bind(reopened)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(if reopened {
            Evidence::default()
        } else {
            Evidence { run, export }
        })
    }

    // Store the decision on exactly the evidence and source that were checked.
    // A resolved record never moves to another run.
    async fn close(&self, evidence: &Evidence, verdict: Verdict<&str>) -> Result<()> {
        let mut db = connect().await?;
        let mut tx = db.begin().await.map_err(unavailable)?;
        self.lock(&mut tx).await?;
        let updated = sqlx::query(
            "UPDATE eval_scheduler_reconciliation
             SET state=CASE WHEN $10::text IS NULL THEN 'unresolved' ELSE 'resolved' END,
                 target_run=$10, rejection=coalesce($11, rejection),
                 rejected_run=CASE WHEN $10::text IS NULL THEN evidence_run ELSE rejected_run END,
                 evidence_run=CASE WHEN $10::text IS NULL THEN NULL ELSE evidence_run END,
                 evidence=CASE WHEN $10::text IS NULL THEN NULL ELSE evidence END
             WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3 AND request_id=$4
                 AND source_range=$5 AND source_version=$6 AND generation=$7
                 AND evidence_run IS NOT DISTINCT FROM $8 AND evidence IS NOT DISTINCT FROM $9
                 AND ($10::text IS NULL OR target_run IS NULL OR target_run=$10)",
        )
        .bind(&self.key.namespace_id)
        .bind(&self.key.workflow_id)
        .bind(&self.key.run_id)
        .bind(&self.request.request_id)
        .bind(self.range)
        .bind(self.version)
        .bind(&self.generation)
        .bind(&evidence.run)
        .bind(&evidence.export)
        .bind(verdict.ok())
        .bind(verdict.err())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if updated.rows_affected() != 1 {
            return Err(Error::unavailable("scheduler evidence changed"));
        }
        tx.commit().await.map_err(unavailable)
    }

    /// Records a run that live history proved without help.
    pub(in crate::engine) async fn prove(&self, run: &str) -> Result<()> {
        let evidence = self.open("proven").await?;
        self.close(&evidence, Ok(run)).await?;
        self.report(format_args!("resolved {run} history"));
        Ok(())
    }

    /// Records a start that history could not prove, and checks the evidence
    /// for it, if there is any. None leaves the start pending.
    ///
    /// Evidence is checked again on every delivery, so a process lost between
    /// resolving the record and recording the run does not skip the check.
    pub(in crate::engine) async fn refuse(&self, reason: &str) -> Result<Option<Proof>> {
        let evidence = self.open(reason).await?;
        let Some(run) = &evidence.run else {
            self.report(format_args!("unresolved {reason} {}", self.generation));
            return Ok(None);
        };
        match self.verify(run, evidence.export.as_deref()).await? {
            Ok((proof, origin)) => {
                self.close(&evidence, Ok(&proof.run_id)).await?;
                self.report(format_args!("resolved {run} {origin}"));
                Ok(Some(proof))
            }
            Err(why) => {
                self.close(&evidence, Err(why)).await?;
                self.report(format_args!("rejected {run} {why}"));
                Ok(None)
            }
        }
    }

    fn report(&self, event: std::fmt::Arguments<'_>) {
        write_marker(
            std::io::stderr(),
            format_args!("scheduler handoff {} {event}", self.request.request_id),
        );
    }

    // Storage failures are errors and leave the evidence in place.
    async fn verify(
        &self,
        run: &str,
        export: Option<&[u8]>,
    ) -> Result<Verdict<(Proof, &'static str)>> {
        if uuid::Uuid::parse_str(run).is_err() {
            return Ok(Err("malformed"));
        }
        let mut lookup = target_lookup(self.shard, &self.key.namespace_id, self.request);
        run.clone_into(&mut lookup.run_id);
        let manager = &self.shard.services().execution_manager;
        let live = match manager.get_workflow_execution(&lookup).await {
            Ok(record) => Some(record.state.execution_state.status()),
            Err(PersistenceError::NotFound(_)) => None,
            Err(err) => return Err(err.into()),
        };
        let proof = match live {
            Some(WorkflowExecutionStatus::Running) => return Ok(Err("running")),
            Some(_) => match self.live(&lookup).await {
                Ok(proof) => proof,
                Err(Error::Service(err)) if matches!(err.kind(), ErrorKind::InvalidArgument) => {
                    return Ok(Err("unmatched"));
                }
                Err(err) => return Err(err),
            },
            None => {
                let Some(export) = export else {
                    return Ok(Err("missing"));
                };
                // Only the stored result ties a copy to what really happened.
                if self.completed.is_none() {
                    return Ok(Err("unconfirmed"));
                }
                match exported(self.request, run, export) {
                    Ok(proof) => proof,
                    Err(why) => return Ok(Err(why)),
                }
            }
        };
        if !proof.agrees(self.completed) {
            return Ok(Err("disagrees"));
        }
        let origin = if live.is_some() { "live" } else { "export" };
        Ok(Ok((proof, origin)))
    }

    // The named run does not have to be the current one.
    async fn live(
        &self,
        lookup: &temporal_persistence::types::WorkflowKeyRequest,
    ) -> Result<Proof> {
        let mut matched = self.request.clone();
        let reference = registration(self.shard, lookup, &mut matched, false).await?;
        let target = WorkflowKey::new(
            &self.key.namespace_id,
            &self.request.workflow_id,
            &lookup.run_id,
        );
        let (_, completion) = receipt(self.shard, &target, &reference, &matched).await?;
        Ok(Proof {
            run_id: lookup.run_id.clone(),
            reference,
            completion: Some(completion),
        })
    }
}

/// Checks a copy of a deleted run. Only a single closed run is accepted, as a
/// copy cannot show that a chain is complete.
fn exported(request: &StartWorkflowExecutionRequest, run: &str, bytes: &[u8]) -> Verdict<Proof> {
    if bytes.len() > MAX_EXPORT {
        return Err("oversized");
    }
    let mut events = History::decode(bytes).map_err(|_| "malformed")?.events;
    if !(3..=MAX_EVENTS).contains(&events.len())
        || events
            .iter()
            .zip(1..)
            .any(|(event, id)| event.event_id != id || event.version != events[0].version)
    {
        return Err("incomplete");
    }
    let close = events.pop().ok_or("incomplete")?;
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) =
        events.swap_remove(0).attributes
    else {
        return Err("incomplete");
    };
    let mut matched = request.clone();
    let reference = registered_start(&start, run, &mut matched).map_err(|_| "unmatched")?;
    if !start.continued_execution_run_id.is_empty()
        || start.initiator() != ContinueAsNewInitiator::Unspecified
    {
        return Err("chained");
    }
    let close_time = close.event_time;
    let (_, outcome) = close
        .attributes
        .and_then(|event| terminal_outcome(&start, event))
        .ok_or("unfinished")?;
    Ok(Proof {
        run_id: run.to_owned(),
        reference,
        completion: Some(ChasmNexusCompletion {
            request_id: request.request_id.clone(),
            close_time,
            outcome: Some(outcome),
            ..Default::default()
        }),
    })
}

/// Counts the open records of a table. Nobody sends the starts of a schedule run
/// that is closed or was replaced under the same ID, so those do not count. This
/// needs a stored row: a run that is merely absent still counts.
macro_rules! open_records {
    ($table:literal, $done:literal) => {
        concat!(
            "SELECT count(*) FROM ",
            $table,
            " r WHERE r.state NOT IN (",
            $done,
            ") AND NOT EXISTS (SELECT 1 FROM current_chasm_executions c
                 WHERE c.namespace_id=uuid_send(r.namespace_id::uuid)
                     AND c.business_id=r.schedule_id AND c.archetype_id=$1
                     AND (c.run_id<>uuid_send(r.schedule_run::uuid) OR c.state=$2))"
        )
    };
}

async fn count_open(db: &mut PgConnection, query: &'static str) -> Result<i64> {
    sqlx::query_scalar(query)
        .bind(i64::from(temporal_chasm::scheduler::archetype()))
        .bind(WorkflowExecutionState::Completed as i32)
        .fetch_one(db)
        .await
        .map_err(unavailable)
}

fn blockers(
    starts: &[BufferedStart],
    resolved: &[(String, Option<String>)],
    unresolved: i64,
    permits: Option<i64>,
) -> Option<String> {
    let unrecorded = starts.iter().filter(|s| s.run_id.is_empty()).count();
    let mismatched = starts
        .iter()
        .filter(|start| {
            !start.run_id.is_empty()
                && resolved.iter().any(|(request, run)| {
                    *request == start.request_id && run.as_ref() != Some(&start.run_id)
                })
        })
        .count();
    if unrecorded == 0 && mismatched == 0 && unresolved == 0 && permits.unwrap_or(0) == 0 {
        return None;
    }
    let mut reason =
        format!("unrecorded={unrecorded} unresolved={unresolved} mismatched={mismatched}");
    if let Some(permits) = permits {
        reason.push_str(&format!(" permits={permits}"));
    }
    Some(reason)
}

/// Why a handoff has to wait. Unresolved records and unsettled permits of every
/// schedule count, but starts without a run ID only for this one. The next owner
/// takes over all schedules, so the caller has to ask for each of them.
///
/// Asking also closes the unused permits of this schedule that another owner has
/// made obsolete, so an earlier answer for another schedule may have improved.
pub(in crate::engine) async fn blocked(
    key: &WorkflowKey,
    shard: i32,
    range: i64,
    version: i64,
    starts: &[BufferedStart],
) -> Result<Option<String>> {
    let mut db = connect().await?;
    let mut tx = db.begin().await.map_err(unavailable)?;
    if !lock_source(&mut tx, key, shard, range, version, &key.run_id).await? {
        return Err(Error::unavailable("scheduler source changed"));
    }
    let unresolved = count_open(
        &mut tx,
        open_records!("eval_scheduler_reconciliation", "'resolved'"),
    )
    .await?;
    let mut records: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT request_id, target_run FROM eval_scheduler_reconciliation
         WHERE namespace_id=$1 AND schedule_id=$2 AND schedule_run=$3",
    )
    .bind(&key.namespace_id)
    .bind(&key.workflow_id)
    .bind(&key.run_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    let mut recovered = Vec::new();
    let permits = if permit::enabled() {
        recovered = permit::recover(&mut tx, key, version, starts).await?;
        records.extend(permit::outcomes(&mut tx, key).await?);
        let query = open_records!("eval_scheduler_permit", "'settled','retired'");
        Some(count_open(&mut tx, query).await?)
    } else {
        None
    };
    tx.commit().await.map_err(unavailable)?;
    permit::report_recovered(&recovered, version);
    Ok(blockers(starts, &records, unresolved, permits))
}

pub(crate) fn is_check(request: &Request<DescribeScheduleRequest>) -> bool {
    enabled() && request.metadata().contains_key(HEADER)
}

pub(crate) fn reply(
    ready: std::result::Result<String, String>,
) -> std::result::Result<Response<DescribeScheduleResponse>, Status> {
    let bound = ready.map_err(|reason| {
        Status::failed_precondition(format!("scheduler handoff blocked: {reason}"))
    })?;
    let mut response = Response::new(DescribeScheduleResponse::default());
    let value = bound
        .parse()
        .map_err(|_| Status::internal("invalid scheduler handoff reply"))?;
    response.metadata_mut().insert(HEADER, value);
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_chasm::component_ref::{ComponentRef, ExecutionKey};
    use temporal_proto::temporal::api::common::v1::WorkflowType;
    use temporal_proto::temporal::api::history::v1::{
        HistoryEvent, WorkflowExecutionCompletedEventAttributes,
        WorkflowExecutionFailedEventAttributes, WorkflowExecutionStartedEventAttributes,
    };

    const RUN: &str = "9f2c1f2e-58a4-4a0b-8f0e-6d1f6a3b5c11";

    fn at(seconds: i64) -> Option<prost_types::Timestamp> {
        Some(prost_types::Timestamp { seconds, nanos: 7 })
    }

    fn request() -> StartWorkflowExecutionRequest {
        let root = ComponentRef::root(
            ExecutionKey {
                namespace_id: "namespace".into(),
                business_id: "schedule".into(),
                run_id: "schedule-run".into(),
            },
            temporal_chasm::scheduler::archetype(),
        );
        StartWorkflowExecutionRequest {
            request_id: "request".into(),
            workflow_id: "target".into(),
            workflow_type: Some(WorkflowType {
                name: "type".into(),
            }),
            completion_callbacks: vec![temporal_chasm::nexus::generate_callback(
                root.serialize(),
                "request",
                true,
            )],
            ..Default::default()
        }
    }

    fn history(request: &StartWorkflowExecutionRequest) -> History {
        let event = |event_id, attributes| HistoryEvent {
            event_id,
            event_time: at(event_id),
            attributes,
            ..Default::default()
        };
        History {
            events: vec![
                event(
                    1,
                    Some(Attributes::WorkflowExecutionStartedEventAttributes(
                        WorkflowExecutionStartedEventAttributes {
                            workflow_id: request.workflow_id.clone(),
                            workflow_type: request.workflow_type.clone(),
                            original_execution_run_id: RUN.into(),
                            first_execution_run_id: RUN.into(),
                            completion_callbacks: request.completion_callbacks.clone(),
                            attempt: 1,
                            ..Default::default()
                        },
                    )),
                ),
                event(2, None),
                event(
                    3,
                    Some(Attributes::WorkflowExecutionCompletedEventAttributes(
                        WorkflowExecutionCompletedEventAttributes::default(),
                    )),
                ),
            ],
        }
    }

    fn started(history: &mut History) -> &mut WorkflowExecutionStartedEventAttributes {
        match history.events[0].attributes.as_mut() {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) => start,
            _ => unreachable!(),
        }
    }

    fn verdict(request: &StartWorkflowExecutionRequest, run: &str, history: &History) -> String {
        match exported(request, run, &history.encode_to_vec()) {
            Ok(proof) => proof.run_id,
            Err(why) => why.into(),
        }
    }

    #[test]
    fn an_export_has_to_be_the_requested_run() {
        let request = request();
        let good = history(&request);
        assert_eq!(verdict(&request, RUN, &good), RUN);
        let proof = exported(&request, RUN, &good.encode_to_vec()).expect("valid export");
        let recorded = |status: WorkflowExecutionStatus, close_time| CompletedResult {
            status: status as i32,
            close_time,
        };
        assert!(proof.agrees(Some(&recorded(WorkflowExecutionStatus::Completed, at(3)))));
        assert!(!proof.agrees(Some(&recorded(WorkflowExecutionStatus::Completed, at(4)))));
        assert!(!proof.agrees(Some(&recorded(WorkflowExecutionStatus::Failed, at(3)))));

        let other = uuid::Uuid::new_v4().to_string();
        assert_eq!(verdict(&request, &other, &good), "unmatched");
        let mut asked = request.clone();
        asked.request_id = "other".into();
        assert_eq!(verdict(&asked, RUN, &good), "unmatched");
        let mut asked = request.clone();
        asked.workflow_type = None;
        assert_eq!(verdict(&asked, RUN, &good), "unmatched");
        assert_eq!(exported(&request, RUN, b"\xff").err(), Some("malformed"));
    }

    #[test]
    fn an_export_has_to_be_one_complete_closed_run() {
        let request = request();
        type Edit = fn(&mut History);
        let edits: [(&str, Edit); 7] = [
            ("incomplete", |h| drop(h.events.remove(1))),
            ("incomplete", |h| h.events[1].event_id = 7),
            ("incomplete", |h| h.events[2].version = 9),
            ("unfinished", |h| h.events[2].attributes = None),
            ("unfinished", |h| {
                h.events[2].attributes = Some(Attributes::WorkflowExecutionFailedEventAttributes(
                    WorkflowExecutionFailedEventAttributes {
                        failure: Some(Default::default()),
                        new_execution_run_id: "next".into(),
                        ..Default::default()
                    },
                ));
            }),
            ("chained", |h| {
                started(h).continued_execution_run_id = "previous".into();
            }),
            ("unmatched", |h| {
                started(h).first_execution_run_id = "previous".into();
            }),
        ];
        for (want, edit) in edits {
            let mut altered = history(&request);
            edit(&mut altered);
            assert_eq!(verdict(&request, RUN, &altered), want);
        }
    }

    #[test]
    fn a_handoff_waits_for_every_start() {
        let start = |request: &str, run: &str| BufferedStart {
            request_id: request.into(),
            run_id: run.into(),
            ..Default::default()
        };
        let record = |run: Option<&str>| vec![("a".to_owned(), run.map(str::to_owned))];
        assert_eq!(blockers(&[], &[], 0, None), None);
        assert_eq!(blockers(&[], &[], 0, Some(0)), None);
        // A permit without an outcome blocks, also if a run was recorded.
        assert_eq!(
            blockers(&[start("a", "run")], &record(None), 0, Some(1)).as_deref(),
            Some("unrecorded=0 unresolved=0 mismatched=1 permits=1")
        );
        assert_eq!(
            blockers(&[start("a", "run")], &record(Some("run")), 0, None),
            None
        );
        for (starts, records, unresolved, want) in [
            // Blocked before the retry is due, when no record exists yet.
            (
                vec![start("a", "")],
                vec![],
                0,
                "unrecorded=1 unresolved=0 mismatched=0",
            ),
            // Resolved, but the run is not recorded yet.
            (
                vec![start("a", "")],
                record(Some("run")),
                0,
                "unrecorded=1 unresolved=0 mismatched=0",
            ),
            (
                vec![start("a", "other")],
                record(Some("run")),
                0,
                "unrecorded=0 unresolved=0 mismatched=1",
            ),
            (
                vec![start("a", "run")],
                record(None),
                1,
                "unrecorded=0 unresolved=1 mismatched=1",
            ),
            // A record of another schedule.
            (vec![], vec![], 2, "unrecorded=0 unresolved=2 mismatched=0"),
        ] {
            assert_eq!(
                blockers(&starts, &records, unresolved, None).as_deref(),
                Some(want)
            );
        }
    }
}
