//! One row in the disposable candidate database. No local authorization
//! survives a process change. Each transition compares the original bytes
//! as well as the phase so a replaced decision cannot inherit a claim.
use super::*;
use sqlx::Connection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgSslMode};
use temporal_chasm::component_ref::ComponentRef;
use temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion;

fn callback_target(
    grant: &Grant,
    request: &api::CompleteNexusOperationChasmRequest,
) -> Result<WorkflowKey> {
    let invalid = || Error::invalid_argument("scheduler callback route mismatch");
    let decision = grant.decision.as_ref().ok_or_else(invalid)?;
    let start = decision.start_request.as_ref().ok_or_else(invalid)?;
    let token = request.completion.as_ref().ok_or_else(invalid)?;
    let route = ComponentRef::deserialize(&token.component_ref)?;
    let expected = temporal_chasm::nexus::generate_callback(
        token.component_ref.clone(),
        &token.request_id,
        true,
    );
    if route.key.namespace_id != decision.namespace_id
        || route.archetype_id != temporal_chasm::scheduler::archetype()
        || token.request_id != start.request_id
        || start.completion_callbacks.as_slice() != [expected]
    {
        return Err(invalid());
    }
    Ok(WorkflowKey::new(
        &decision.namespace_id,
        &start.workflow_id,
        &grant.target_run,
    ))
}

// Completion handling drops the execution watermark before resolving the root.
// Take the exact registration from the durable decision, and accept only the
// reference that it becomes at the same consistency level.
fn registered(
    start: &StartWorkflowExecutionRequest,
    reference: &ComponentRef,
) -> Result<ComponentRef> {
    use temporal_chasm::component_ref::RefConsistency;
    use temporal_proto::temporal::api::common::v1::callback::Variant;
    let invalid = || Error::invalid_argument("untrusted scheduler completion");
    let [callback] = start.completion_callbacks.as_slice() else {
        return Err(invalid());
    };
    let Some(Variant::Nexus(nexus)) = &callback.variant else {
        return Err(invalid());
    };
    let token = nexus
        .header
        .get("temporal-callback-token")
        .ok_or_else(invalid)?;
    let (raw, action) =
        temporal_chasm::nexus::unpack_callback_token(token).map_err(|_| invalid())?;
    let stored = ComponentRef::deserialize(&raw)?;
    let resolved = stored
        .clone()
        .for_consistency(RefConsistency::ComponentCreation)?;
    if action != start.request_id || resolved != *reference {
        return Err(invalid());
    }
    Ok(stored)
}

pub(in crate::engine) async fn validate_callback_task(
    shard: &dyn ShardContext,
    task: &WorkflowKey,
    request: &api::CompleteNexusOperationChasmRequest,
) -> Result<()> {
    let mut db = connect().await?;
    let (grant, _, phase) = snapshot(&mut db).await?;
    let mut target = callback_target(&grant, request)?;
    if phase == "resumed" {
        let token = request
            .completion
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("missing callback"))?;
        let route = ComponentRef::deserialize(&token.component_ref)?;
        let start = grant
            .decision
            .as_ref()
            .and_then(|decision| decision.start_request.as_ref())
            .ok_or_else(|| Error::invalid_argument("missing scheduler decision"))?;
        target.run_id = history::receipt(shard, &target, &route, start).await?.0;
    }
    if phase != "resumed" || target != *task {
        return Err(Error::invalid_argument(
            "scheduler callback target mismatch",
        ));
    }
    Ok(())
}

pub(in crate::engine) async fn routed_target(
    shard: &dyn ShardContext,
    reference: &ComponentRef,
    completion: &ChasmNexusCompletion,
) -> Result<WorkflowKey> {
    let invalid = || Error::invalid_argument("untrusted scheduler completion");
    let mut db = connect().await?;
    let (bytes, reserved): (Vec<u8>, String) = sqlx::query_as(
        "SELECT decision,reserved FROM eval_scheduler_grant
         WHERE slot=1 AND phase='resumed' AND epoch=2",
    )
    .fetch_optional(&mut db)
    .await
    .map_err(unavailable)?
    .ok_or_else(invalid)?;
    let grant = Grant::decode(bytes.as_slice()).map_err(|_| invalid())?;
    let decision = grant.decision.ok_or_else(invalid)?;
    let mut start = decision.start_request.ok_or_else(invalid)?;
    let target = WorkflowKey::new(decision.namespace_id, &start.workflow_id, reserved);
    if target.run_id != grant.target_run
        || target.namespace_id != reference.key.namespace_id
        || start.request_id != completion.request_id
    {
        return Err(invalid());
    }
    let registration = registered(&start, reference)?;
    match std::env::var("EVALS_CLAIM_PHASE").as_deref() {
        Ok("changed-input") => start.input = None,
        Ok("changed-policy") => start.retry_policy = None,
        _ => {}
    }
    let (_, expected) = history::receipt(shard, &target, &registration, &start).await?;
    if completion != &expected {
        return Err(invalid());
    }
    Ok(target)
}

pub(super) fn enabled() -> bool {
    std::env::var("EVALS_CLAIM_POSTGRES").as_deref() == Ok("1")
}

pub(super) fn unavailable(_: sqlx::Error) -> Error {
    Error::unavailable("scheduler fixture database unavailable")
}

pub(super) async fn connect() -> Result<PgConnection> {
    let env = |name| std::env::var(name).unwrap_or_default();
    if env("DBNAME") != "temporal_rust_history"
        || env("POSTGRES_SEEDS") != "127.0.0.1"
        || env("DB_PORT") != "5432"
        || std::env::var_os("EVALS_SCHEDULER_GRANT_DIR").is_some()
    {
        return Err(Error::internal("requires isolated scheduler database"));
    }
    let options = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(5432)
        .ssl_mode(PgSslMode::Disable)
        .database("temporal_rust_history")
        .username(&env("POSTGRES_USER"))
        .password(&env("POSTGRES_PWD"));
    PgConnection::connect_with(&options)
        .await
        .map_err(unavailable)
}

pub(super) async fn lock_source(
    db: &mut PgConnection,
    key: &WorkflowKey,
    shard: i32,
    range: i64,
    version: i64,
    run: &str,
) -> Result<bool> {
    let row = sqlx::query(
        "SELECT 1 FROM shards s
         JOIN current_chasm_executions c ON c.shard_id=s.shard_id
         JOIN executions e ON e.shard_id=c.shard_id AND e.namespace_id=c.namespace_id
             AND e.workflow_id=c.business_id AND e.run_id=c.run_id
         WHERE s.shard_id=$1 AND s.range_id=$2 AND c.namespace_id=uuid_send($3::text::uuid)
             AND c.business_id=$4 AND c.archetype_id=$5 AND c.run_id=uuid_send($6::text::uuid)
             AND e.db_record_version=$7 FOR SHARE OF s,c,e",
    )
    .bind(shard)
    .bind(range)
    .bind(&key.namespace_id)
    .bind(&key.workflow_id)
    .bind(i64::from(temporal_chasm::scheduler::archetype()))
    .bind(run)
    .bind(version)
    .fetch_optional(db)
    .await
    .map_err(unavailable)?;
    Ok(row.is_some())
}

pub(super) async fn publish(
    grant: &Grant,
    key: &WorkflowKey,
    shard: i32,
    range: i64,
    version: i64,
    rearm: bool,
) -> Result<()> {
    let mut db = connect().await?;
    let mut tx = db.begin().await.map_err(unavailable)?;
    let run = key.run_id.as_str();
    if !lock_source(&mut tx, key, shard, range, version, run).await? {
        return Err(Error::unavailable(
            "scheduler source changed before publication",
        ));
    }
    if committed_fixture() {
        let other = uuid::Uuid::new_v4().to_string();
        if lock_source(&mut tx, key, shard, range.saturating_sub(1), version, run).await?
            || lock_source(&mut tx, key, shard, range, version.saturating_sub(1), run).await?
            || lock_source(&mut tx, key, shard, range, version, &other).await?
        {
            return Err(Error::internal("stale scheduler source accepted"));
        }
    }
    if rearm {
        advance_locked(&mut tx, grant, "claimed", "rearmed").await?;
    } else {
        issue(&mut tx, grant).await?;
    }
    let recorded = sqlx::query(
        "UPDATE eval_scheduler_grant SET source_range=$1, source_version=$2
         WHERE slot=1 AND reserved=$3 AND decision=$4",
    )
    .bind(range)
    .bind(version)
    .bind(&grant.target_run)
    .bind(grant.encode_to_vec())
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    if recorded.rows_affected() != 1 {
        return Err(Error::invalid_argument("changed scheduler decision"));
    }
    tx.commit().await.map_err(unavailable)?;
    if committed_fixture() {
        eprintln!("scheduler publication fenced {rearm} {shard} {range} {version} {run}");
    }
    Ok(())
}

pub(super) async fn reconcile(
    grant: &Grant,
    source: &WorkflowKey,
    source_id: i32,
    source_range: i64,
    target_id: i32,
    target_range: i64,
    target_version: i64,
) -> Result<()> {
    let invalid = || Error::invalid_argument("stale scheduler reconciliation");
    let decision = grant.decision.as_ref().ok_or_else(invalid)?;
    let start = decision.start_request.as_ref().ok_or_else(invalid)?;
    let mut db = connect().await?;
    let mut tx = db.begin().await.map_err(unavailable)?;
    let version: i64 = sqlx::query_scalar(
        "SELECT source_version FROM eval_scheduler_grant WHERE slot=1
         AND decision=$1 AND reserved=$2 AND source_range=$3 AND phase='rearmed'
         AND epoch=2 AND holder=$4 AND deadline>clock_timestamp()",
    )
    .bind(grant.encode_to_vec())
    .bind(&grant.target_run)
    .bind(source_range)
    .bind(i64::from(std::process::id()))
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?
    .ok_or_else(invalid)?;
    if !lock_source(
        &mut tx,
        source,
        source_id,
        source_range,
        version,
        &source.run_id,
    )
    .await?
    {
        return Err(invalid());
    }
    let current = sqlx::query(
        "SELECT 1 FROM shards s JOIN current_executions c ON c.shard_id=s.shard_id
         JOIN executions e USING (namespace_id,workflow_id,run_id)
         WHERE e.shard_id=s.shard_id AND s.shard_id=$1 AND s.range_id=$2
           AND c.namespace_id=uuid_send($3::text::uuid) AND c.workflow_id=$4
           AND c.run_id=uuid_send($5::text::uuid) AND c.create_request_id=$6
           AND e.db_record_version=$7 FOR SHARE OF s,c,e",
    )
    .bind(target_id)
    .bind(target_range)
    .bind(&decision.namespace_id)
    .bind(&start.workflow_id)
    .bind(&grant.target_run)
    .bind(&start.request_id)
    .bind(target_version)
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?;
    if current.is_none() {
        return Err(invalid());
    }
    advance_locked(&mut tx, grant, "rearmed", "resumed").await?;
    let result = sqlx::query(
        "UPDATE eval_scheduler_grant SET target_version=$1 WHERE slot=1 AND phase='resumed'
         AND source_version=$2 AND source_range=$3 AND target_version IS NULL",
    )
    .bind(target_version)
    .bind(version)
    .bind(source_range)
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    if result.rows_affected() != 1 {
        return Err(invalid());
    }
    tx.commit().await.map_err(unavailable)
}

async fn issue(db: &mut PgConnection, grant: &Grant) -> Result<()> {
    sqlx::query(
        "INSERT INTO eval_scheduler_grant (slot, decision, reserved, phase, issuer)
         VALUES (1, $1, $2, 'issued', $3)",
    )
    .bind(grant.encode_to_vec())
    .bind(&grant.target_run)
    .bind(i64::from(std::process::id()))
    .execute(db)
    .await
    .map_err(unavailable)?;
    Ok(())
}

async fn snapshot(db: &mut PgConnection) -> Result<(Grant, Vec<u8>, String)> {
    let (bytes, phase): (Vec<u8>, String) =
        sqlx::query_as("SELECT decision, phase FROM eval_scheduler_grant WHERE slot = 1")
            .fetch_one(db)
            .await
            .map_err(unavailable)?;
    let grant = Grant::decode(bytes.as_slice())
        .map_err(|_| Error::internal("invalid scheduler decision"))?;
    Ok((grant, bytes, phase))
}

pub(super) async fn load(expected: &str) -> Result<Grant> {
    let (grant, _, phase) = snapshot(&mut connect().await?).await?;
    if phase != expected {
        return Err(Error::invalid_argument("inactive scheduler claim"));
    }
    Ok(grant)
}

async fn compete(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    bytes: &[u8],
    run: &str,
) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE eval_scheduler_grant SET phase='claimed', holder=$1, winner=pg_backend_pid(),
         epoch=1, deadline=clock_timestamp()+interval '3 seconds'
         WHERE slot=1 AND phase='issued' AND epoch=0 AND decision=$2 AND reserved=$3",
    )
    .bind(i64::from(std::process::id()))
    .bind(bytes)
    .bind(run)
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(result.rows_affected() == 1)
}

async fn race(grant: &Grant) -> Result<()> {
    let mut left = connect().await?;
    let mut right = connect().await?;
    let mut first = left.begin().await.map_err(unavailable)?;
    let mut second = right.begin().await.map_err(unavailable)?;
    let observed = snapshot(&mut first).await?;
    if observed.0 != *grant || observed.2 != "issued" || snapshot(&mut second).await? != observed {
        return Err(Error::invalid_argument("inactive scheduler claim"));
    }
    let (one, two) = tokio::try_join!(
        compete(first, &observed.1, &grant.target_run),
        compete(second, &observed.1, &grant.target_run),
    )?;
    if one == two {
        return Err(Error::internal("expected exactly one scheduler claimant"));
    }
    let loser = if one { &mut right } else { &mut left };
    let loser_id: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *loser)
        .await
        .map_err(unavailable)?;
    if confirm(
        loser,
        &observed.1,
        &grant.target_run,
        1,
        i64::from(std::process::id()),
        loser_id,
    )
    .await?
    {
        return Err(Error::internal("losing scheduler claimant confirmed"));
    }
    let winner: i32 = sqlx::query_scalar(
        "SELECT winner FROM eval_scheduler_grant WHERE slot=1 AND deadline>clock_timestamp()",
    )
    .fetch_one(loser)
    .await
    .map_err(unavailable)?;
    if winner == loser_id {
        return Err(Error::internal("scheduler claimant identity mismatch"));
    }
    eprintln!(
        "scheduler lease race {winner} {loser_id} {}",
        grant.target_run
    );
    Ok(())
}

async fn confirm(
    db: &mut PgConnection,
    bytes: &[u8],
    run: &str,
    epoch: i64,
    owner: i64,
    winner: i32,
) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE eval_scheduler_grant SET phase='resumed' WHERE slot=1 AND decision=$1
         AND reserved=$2 AND epoch=$3 AND holder=$4 AND deadline > clock_timestamp()
         AND winner=$5 AND phase IN ('claimed','rearmed')",
    )
    .bind(bytes)
    .bind(run)
    .bind(epoch)
    .bind(owner)
    .bind(winner)
    .execute(db)
    .await
    .map_err(unavailable)?;
    Ok(result.rows_affected() == 1)
}

pub(super) async fn advance(grant: &Grant, from: &str, to: &str) -> Result<()> {
    let mut db = connect().await?;
    advance_locked(&mut db, grant, from, to).await
}

async fn advance_locked(db: &mut PgConnection, grant: &Grant, from: &str, to: &str) -> Result<()> {
    let (stored, bytes, phase) = snapshot(db).await?;
    if &stored != grant || phase != from {
        return Err(Error::invalid_argument("inactive scheduler claim"));
    }
    if committed_fixture() {
        let owner = i64::from(std::process::id());
        let winner: i32 =
            sqlx::query_scalar("SELECT winner FROM eval_scheduler_grant WHERE slot=1")
                .fetch_one(&mut *db)
                .await
                .map_err(unavailable)?;
        if to == "resumed" {
            if !confirm(db, &bytes, &grant.target_run, 2, owner, winner).await? {
                return Err(Error::invalid_argument("inactive scheduler claim"));
            }
            return Ok(());
        }
        let issuer: i64 = sqlx::query_scalar(
            "SELECT issuer FROM eval_scheduler_grant WHERE slot=1 AND epoch=1
             AND holder=issuer AND deadline <= clock_timestamp()",
        )
        .fetch_one(&mut *db)
        .await
        .map_err(unavailable)?;
        if confirm(db, &bytes, &grant.target_run, 1, issuer, winner).await? {
            return Err(Error::internal("expired scheduler confirmation accepted"));
        }
        let result = sqlx::query(
            "UPDATE eval_scheduler_grant SET phase='rearmed', holder=$1, epoch=2,
             deadline=clock_timestamp()+interval '30 seconds' WHERE slot=1 AND epoch=1
             AND phase='claimed' AND issuer<>$1 AND deadline<=clock_timestamp()
             AND decision=$2 AND reserved=$3",
        )
        .bind(owner)
        .bind(&bytes)
        .bind(&grant.target_run)
        .execute(&mut *db)
        .await
        .map_err(unavailable)?;
        if result.rows_affected() != 1
            || confirm(db, &bytes, &grant.target_run, 1, owner, winner).await?
            || confirm(db, &bytes, &grant.target_run, 2, issuer, winner).await?
        {
            return Err(Error::internal("scheduler lease fencing failed"));
        }
        eprintln!(
            "scheduler lease fenced {issuer} {owner} {}",
            grant.target_run
        );
        return Ok(());
    }
    let updated = sqlx::query(
        "UPDATE eval_scheduler_grant SET phase = $1, holder = $2
         WHERE slot = 1 AND phase = $3 AND decision = $4 AND reserved = $5
         AND ($1 <> 'rearmed' OR issuer <> $2)",
    )
    .bind(to)
    .bind(i64::from(std::process::id()))
    .bind(from)
    .bind(bytes)
    .bind(&grant.target_run)
    .execute(&mut *db)
    .await
    .map_err(unavailable)?;
    if updated.rows_affected() != 1 {
        return Err(Error::invalid_argument("inactive scheduler claim"));
    }
    Ok(())
}

pub(super) async fn claim(input: &api::StartWorkflowExecutionRequest) -> Result<String> {
    let (grant, _, _) = snapshot(&mut connect().await?).await?;
    if grant.decision.as_ref() != Some(input) {
        return Err(Error::invalid_argument("scheduler grant mismatch"));
    }
    if recovering() {
        if committed_fixture() {
            return Err(Error::invalid_argument(
                "missing committed scheduler target",
            ));
        }
        advance(&grant, "rearmed", "resumed").await?;
    } else if committed_fixture() {
        race(&grant).await?;
    } else {
        advance(&grant, "issued", "claimed").await?;
        if std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("hold") {
            std::future::pending::<()>().await;
        }
    }
    Ok(grant.target_run)
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_chasm::component_ref::ExecutionKey;
    use temporal_proto::temporal::server::api::persistence::v1::VersionedTransition;

    #[test]
    fn registration_ignores_only_the_execution_watermark() {
        let root = ComponentRef::root(
            ExecutionKey {
                namespace_id: "namespace".into(),
                business_id: "schedule".into(),
                run_id: "run".into(),
            },
            temporal_chasm::scheduler::archetype(),
        );
        let mut stored = root.clone();
        stored.execution_last_update = Some(VersionedTransition {
            namespace_failover_version: 1,
            transition_count: 7,
        });
        let mut start = StartWorkflowExecutionRequest {
            request_id: "action".into(),
            completion_callbacks: vec![temporal_chasm::nexus::generate_callback(
                stored.serialize(),
                "action",
                true,
            )],
            ..Default::default()
        };
        assert_eq!(registered(&start, &root).unwrap(), stored);
        let mut replaced = root.clone();
        replaced.key.run_id = "other".into();
        assert!(registered(&start, &replaced).is_err());
        start.request_id = "other".into();
        assert!(registered(&start, &root).is_err());
    }
}
