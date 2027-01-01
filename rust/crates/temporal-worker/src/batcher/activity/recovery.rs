//! Optional PostgreSQL journal for workflow cancellation by visibility query.
//! Provision recovery.sql separately. All attempts must use the same database.
use super::*;
use crate::batcher::{read_bytes, write_bytes};
use prost::Message;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        workflowservice::v1::start_batch_operation_request::Operation,
    },
    server::api::historyservice::v1::DescribeMutableStateRequest,
};

const CHECKPOINT_LIMIT: usize = 1024 * 1024;

// The frontend measures the serialized Details field, including metadata and
// the repeated Payload framing. The JSON body alone understates that size.
fn check_size(details: &Payloads) -> Result<(), Error> {
    let size = details.encoded_len();
    if size > CHECKPOINT_LIMIT {
        return Err(Error::application(
            format!(
                "batch page save checkpoint is {size} bytes, limit is {CHECKPOINT_LIMIT} bytes"
            ),
            "BatchJournalError",
            true,
        ));
    }
    Ok(())
}

// Only a failed, pre-dispatch save supplies this additional heartbeat field.
// A normal heartbeat (including stock Go) cannot authorize a missing page.
#[derive(Default, Deserialize, Serialize)]
struct SaveCheckpoint {
    #[serde(flatten)]
    progress: Progress,
    #[serde(rename = "PendingSelection")]
    pending: Option<PendingSelection>,
}

#[derive(Deserialize, Serialize)]
struct PendingSelection {
    run: String,
    namespace_id: String,
    job: String,
    selector: String,
    page: i64,
    #[serde(serialize_with = "write_bytes", deserialize_with = "read_bytes")]
    incoming: Bytes,
    members: String,
    #[serde(serialize_with = "write_bytes", deserialize_with = "read_bytes")]
    outgoing: Bytes,
}

#[derive(Clone)]
pub(super) struct Journal {
    pool: PgPool,
    run: String,
    job: String,
    namespace_id: String,
    attempt: i32,
}

fn failure(message: &str) -> Error {
    Error::application(message, "BatchJournalError", true)
}

fn unavailable(_: sqlx::Error) -> Error {
    failure("batch journal unavailable before page dispatch")
}

fn transient(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => true,
        sqlx::Error::Database(db) => db.code().is_some_and(|code| {
            code.starts_with("08")
                || matches!(
                    code.as_ref(),
                    "57P01" | "57P02" | "57P03" | "40001" | "40P01"
                )
        }),
        _ => false,
    }
}

// A lost reply can mean the transaction committed. Retry the whole target
// through the processor budget so both the intent and History are read again.
fn target_error(error: sqlx::Error) -> Failed {
    if transient(&error) {
        Failed {
            error: ServiceError::unavailable("batch target journal temporarily unavailable"),
            retry: Retry::Journal,
        }
    } else {
        conflict()
    }
}

fn conflict() -> Failed {
    Failed {
        error: ServiceError::unknown("unproven cancellation ownership"),
        retry: Retry::Never,
    }
}

impl Journal {
    pub(super) fn configured(
        context: &ActivityContext,
        input: &BatchOperationInput,
    ) -> Result<Option<Self>, Error> {
        let Some(req) = input.request.as_ref() else {
            return Ok(None);
        };
        if input.admin_request.is_some()
            || req.visibility_query.is_empty()
            || !req.target_executions.is_empty()
            || !matches!(
                req.operation.as_ref(),
                Some(Operation::CancellationOperation(_))
            )
        {
            return Ok(None);
        }
        let Some(url) = std::env::var_os("TEMPORAL_WORKER_BATCH_JOURNAL_URL") else {
            return Ok(None);
        };
        let run = &context.info.workflow_execution.run_id;
        if run.is_empty() || req.job_id.is_empty() || input.namespace_id.is_empty() {
            return Err(failure("missing batch journal identity"));
        }
        let url = url
            .to_str()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| failure("invalid batch journal URL"))?;
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect_lazy(url)
            .map_err(|_| failure("invalid batch journal URL"))?;
        Ok(Some(Self {
            pool,
            run: run.clone(),
            job: req.job_id.clone(),
            namespace_id: input.namespace_id.clone(),
            attempt: context.info.attempt,
        }))
    }

    pub(super) async fn lookup(
        &self,
        context: &ActivityContext,
        query: &str,
        number: i64,
        token: &Bytes,
    ) -> Result<Option<Page>, Error> {
        let row = sqlx::query_as::<_, (String, Vec<u8>)>(
            "UPDATE batch_journal.selection SET replayed=true
             WHERE job_run=$1 AND page=$2 AND namespace_id=$3 AND job_id=$4
             AND selector=$5 AND incoming=$6 RETURNING members,outgoing",
        )
        .bind(&self.run)
        .bind(number)
        .bind(&self.namespace_id)
        .bind(&self.job)
        .bind(query)
        .bind(token.as_ref())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| {
            if self.attempt > 1 && transient(&error) {
                Error::application(
                    "batch journal unavailable during page recovery",
                    "BatchJournalUnavailable",
                    false,
                )
            } else {
                unavailable(error)
            }
        })?;
        let progress = last_progress(context);
        let first = progress.as_ref().map_or(0, |p| p.current_page);
        let resumed = self.attempt > 1 && first == number;
        let pending = if resumed {
            let details = value::first(context.info.heartbeat_details.as_ref());
            value::from_json::<SaveCheckpoint>(details)
                .map_err(|_| failure("invalid page save checkpoint"))?
                .pending
        } else {
            None
        };
        if let Some(saved) = &pending
            && (saved.run != self.run
                || saved.namespace_id != self.namespace_id
                || saved.job != self.job
                || saved.page != number
                || saved.incoming != token
                || saved.selector != query)
        {
            return Err(failure("mismatched page save checkpoint"));
        }
        let restore = row.is_none() && pending.is_some();
        let (json, next) = match (row, pending) {
            (Some((json, next)), pending) => {
                if pending.is_some_and(|p| p.members != json || p.outgoing != next) {
                    return Err(failure("mismatched committed selection"));
                }
                (json, next)
            }
            (None, Some(saved)) => (saved.members, saved.outgoing.to_vec()),
            (None, None) if resumed => {
                return Err(failure("missing or mismatched first-dispatch page"));
            }
            (None, None) => return Ok(None),
        };
        let rows: Vec<(String, String)> =
            serde_json::from_str(&json).map_err(|_| failure("invalid batch journal members"))?;
        let mut targets = Vec::with_capacity(rows.len());
        for (workflow_id, run_id) in rows {
            if workflow_id.is_empty() || run_id.is_empty() {
                return Err(failure("incomplete journal target"));
            }
            targets.push(Target::from(WorkflowExecution {
                workflow_id,
                run_id,
            }));
        }
        let next = Bytes::from(next);
        if restore {
            let progress = progress.ok_or_else(|| failure("missing checkpoint"))?;
            self.save(context, query, &progress, &targets, &next)
                .await?;
        }
        Ok(Some(Page::new(number, targets, next)))
    }

    pub(super) async fn save(
        &self,
        context: &ActivityContext,
        query: &str,
        progress: &Progress,
        targets: &[Target],
        next: &Bytes,
    ) -> Result<(), Error> {
        let members: Vec<_> = targets
            .iter()
            .map(|t| (&t.execution.workflow_id, &t.execution.run_id))
            .collect();
        if members
            .iter()
            .any(|(id, run)| id.is_empty() || run.is_empty())
        {
            return Err(failure("incomplete visibility target"));
        }
        let json = serde_json::to_string(&members).map_err(|_| failure("invalid page"))?;
        let result = sqlx::query(
            "INSERT INTO batch_journal.selection
             (job_run,page,namespace_id,job_id,selector,incoming,members,outgoing,attempt)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        )
        .bind(&self.run)
        .bind(progress.current_page)
        .bind(&self.namespace_id)
        .bind(&self.job)
        .bind(query)
        .bind(progress.page_token.as_ref())
        .bind(&json)
        .bind(next.as_ref())
        .bind(self.attempt)
        .execute(&self.pool)
        .await;
        if let Err(error) = result {
            if !transient(&error) {
                return Err(unavailable(error));
            }
            let checkpoint = value::json(&SaveCheckpoint {
                progress: progress.clone(),
                pending: Some(PendingSelection {
                    run: self.run.clone(),
                    namespace_id: self.namespace_id.clone(),
                    job: self.job.clone(),
                    selector: query.to_owned(),
                    page: progress.current_page,
                    incoming: progress.page_token.clone(),
                    members: json,
                    outgoing: next.clone(),
                }),
            });
            let details = value::single(checkpoint);
            check_size(&details)?;
            context.heartbeat(Some(details));
            return Err(Error::application(
                "batch journal page save interrupted",
                "BatchJournalUnavailable",
                false,
            ));
        }
        Ok(())
    }

    async fn winner(&self, batcher: &Batcher, target: &Target) -> Result<String, Failed> {
        let mut request = tonic::Request::new(DescribeMutableStateRequest {
            namespace_id: self.namespace_id.clone(),
            execution: Some(target.execution.clone()),
            archetype_id: temporal_persistence::types::workflow_archetype_id(),
            ..Default::default()
        });
        temporal_common::headers::propagate_current(request.metadata_mut());
        let state = batcher
            .history
            .describe_mutable_state(request)
            .await
            .map_err(|_| conflict())?
            .into_inner()
            .database_mutable_state
            .ok_or_else(conflict)?;
        let info = state.execution_info.ok_or_else(conflict)?;
        let execution = state.execution_state.ok_or_else(conflict)?;
        if info.namespace_id != self.namespace_id
            || info.workflow_id != target.execution.workflow_id
            || execution.run_id != target.execution.run_id
            || info.cancel_requested == info.cancel_request_id.is_empty()
        {
            return Err(conflict());
        }
        Ok(info.cancel_request_id)
    }

    async fn deny(&self, target: &str, id: &str, winner: &str, reason: &str) -> Result<(), Failed> {
        sqlx::query(
            "INSERT INTO batch_journal.denied VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
        )
        .bind(&self.run)
        .bind(target)
        .bind(id)
        .bind(winner)
        .bind(reason)
        .execute(&self.pool)
        .await
        .map_err(|_| conflict())?;
        Err(conflict())
    }

    pub(super) async fn apply(
        &self,
        batcher: &Batcher,
        caller: &Caller<'_>,
        target: &mut Target,
    ) -> Result<(), Failed> {
        let id = caller.id("cancel", target);
        let key = target.execution.run_id.clone();
        let saved = sqlx::query_as::<_, (String, bool)>(
            "SELECT request,confirmed FROM batch_journal.intent WHERE job_run=$1 AND target=$2",
        )
        .bind(&self.run)
        .bind(&key)
        .fetch_optional(&self.pool)
        .await
        .map_err(target_error)?;
        let before = self.winner(batcher, target).await?;
        let replay = !before.is_empty();
        if replay && before != id {
            return self.deny(&key, &id, &before, "foreign winner").await;
        }
        match saved {
            None if replay => return self.deny(&key, &id, &before, "missing intent").await,
            Some((request, confirmed)) if request != id || (confirmed && !replay) => {
                return self.deny(&key, &id, &before, "inconsistent intent").await;
            }
            None => {
                sqlx::query("INSERT INTO batch_journal.intent(job_run,target,request,attempt) VALUES($1,$2,$3,$4)")
                    .bind(&self.run).bind(&key).bind(&id).bind(self.attempt)
                    .execute(&self.pool).await.map_err(target_error)?;
            }
            Some(_) => {}
        }
        // A transport failure can follow a committed write. Only the persisted ID
        // can authorize credit, including when the public call returned success.
        let dispatch = if replay {
            Ok(())
        } else {
            tracing::debug!("Dispatching journal cancellation {id}");
            caller.apply(target).await
        };
        let actual = self.winner(batcher, target).await?;
        if actual.is_empty() {
            dispatch?;
            return Err(conflict());
        }
        if actual != id {
            return self
                .deny(&key, &id, &actual, "post-dispatch conflict")
                .await;
        }
        let result = sqlx::query(
            "UPDATE batch_journal.intent SET confirmed=true,recovered=$3,winner=$4
             WHERE job_run=$1 AND target=$2 AND request=$4",
        )
        .bind(&self.run)
        .bind(&key)
        .bind(replay)
        .bind(&actual)
        .execute(&self.pool)
        .await
        .map_err(target_error)?;
        if result.rows_affected() != 1 {
            return Err(conflict());
        }
        Ok(())
    }
}

#[test]
fn page_checkpoint_wire_boundary() {
    // Size a real 1,000-member selection, including escaped JSON and cursors.
    let make = |extra: usize| {
        let members: Vec<_> = (0..1000)
            .map(|i| {
                let width = 900 + extra / 1000 + usize::from(i < extra % 1000);
                (format!("{i}-{}", "x".repeat(width)), format!("{i:036}"))
            })
            .collect();
        let progress = Progress {
            current_page: 2,
            page_token: Bytes::from_static(b"incoming"),
            success_count: 2000,
            total_estimate: 4000,
            ..Default::default()
        };
        let pending = PendingSelection {
            run: "batch-run".into(),
            namespace_id: "namespace".into(),
            job: "job".into(),
            selector: "WorkflowType = 'test'".into(),
            page: progress.current_page,
            incoming: progress.page_token.clone(),
            members: serde_json::to_string(&members).unwrap(),
            outgoing: Bytes::from_static(b"outgoing"),
        };
        value::single(value::json(&SaveCheckpoint {
            progress,
            pending: Some(pending),
        }))
    };
    let base = make(0).encode_to_vec().len();
    for size in [1_048_575, 1_048_576, 1_048_577] {
        let details = make(size - base);
        let wire = details.encode_to_vec();
        let json = details.payloads[0].data.len();
        let actual = wire.len();
        println!("checkpoint JSON={json} serialized={actual} members=1000");
        assert_eq!(wire.len(), size);
        assert!(json < CHECKPOINT_LIMIT);
        let decoded = Payloads::decode(wire.as_slice()).unwrap();
        if size > CHECKPOINT_LIMIT {
            let error = check_size(&decoded).unwrap_err();
            assert!(error.application_info().unwrap().non_retryable);
            assert_eq!(
                error.failure().message,
                "batch page save checkpoint is 1048577 bytes, limit is 1048576 bytes"
            );
        } else {
            check_size(&decoded).unwrap();
            let saved = value::from_json::<SaveCheckpoint>(value::first(Some(&decoded))).unwrap();
            let members = saved.pending.unwrap().members;
            let rows: Vec<(String, String)> = serde_json::from_str(&members).unwrap();
            assert_eq!(rows.len(), 1000);
            assert_eq!(saved.progress.success_count, 2000);
        }
    }
}
