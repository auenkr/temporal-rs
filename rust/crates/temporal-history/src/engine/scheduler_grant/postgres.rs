//! One row in the disposable candidate database. No local authorization
//! survives a process change. Each transition compares the original bytes
//! as well as the phase so a replaced decision cannot inherit a claim.
use super::*;
use sqlx::Connection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgSslMode};
use temporal_chasm::component_ref::ComponentRef;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNexusCompletion, chasm_nexus_completion::Outcome as Stored,
};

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

pub(in crate::engine) async fn publish_callback(
    task: &WorkflowKey,
    request: &api::CompleteNexusOperationChasmRequest,
) -> Result<()> {
    let mut db = connect().await?;
    let (grant, bytes, phase) = snapshot(&mut db).await?;
    if phase != "resumed" || callback_target(&grant, request)? != *task {
        return Err(Error::invalid_argument(
            "scheduler callback target mismatch",
        ));
    }
    let result = sqlx::query(
        "UPDATE eval_scheduler_grant SET receipt=$1 WHERE slot=1 AND phase='resumed'
         AND epoch=2 AND decision=$2 AND reserved=$3 AND (receipt IS NULL OR receipt=$1)",
    )
    .bind(request.encode_to_vec())
    .bind(bytes)
    .bind(&task.run_id)
    .execute(&mut db)
    .await
    .map_err(unavailable)?;
    if result.rows_affected() != 1 {
        return Err(Error::invalid_argument(
            "scheduler callback publication failed",
        ));
    }
    Ok(())
}

pub(in crate::engine) async fn routed_target(
    reference: &ComponentRef,
    completion: &ChasmNexusCompletion,
) -> Result<WorkflowKey> {
    use api::complete_nexus_operation_chasm_request::Outcome;
    let invalid = || Error::invalid_argument("untrusted scheduler completion");
    let mut db = connect().await?;
    let (bytes, receipt, reserved): (Vec<u8>, Option<Vec<u8>>, String) = sqlx::query_as(
        "SELECT decision,receipt,reserved FROM eval_scheduler_grant
         WHERE slot=1 AND phase='resumed' AND epoch=2",
    )
    .fetch_optional(&mut db)
    .await
    .map_err(unavailable)?
    .ok_or_else(invalid)?;
    let grant = Grant::decode(bytes.as_slice()).map_err(|_| invalid())?;
    let request =
        api::CompleteNexusOperationChasmRequest::decode(receipt.as_deref().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
    let target = callback_target(&grant, &request)?;
    let token = request.completion.ok_or_else(invalid)?;
    let expected = ChasmNexusCompletion {
        request_id: token.request_id,
        close_time: request.close_time,
        outcome: Some(match request.outcome.ok_or_else(invalid)? {
            Outcome::Success(value) => Stored::Success(value),
            Outcome::Failure(value) => Stored::Failure(value),
        }),
        ..Default::default()
    };
    if target.run_id != reserved
        || token.component_ref.as_ref() != reference.serialize().as_slice()
        || completion != &expected
    {
        return Err(invalid());
    }
    Ok(target)
}

pub(super) fn enabled() -> bool {
    std::env::var("EVALS_CLAIM_POSTGRES").as_deref() == Ok("1")
}

fn unavailable(_: sqlx::Error) -> Error {
    Error::unavailable("scheduler fixture database unavailable")
}

async fn connect() -> Result<PgConnection> {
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

pub(super) async fn issue(grant: &Grant) -> Result<()> {
    let mut db = connect().await?;
    sqlx::query(
        "INSERT INTO eval_scheduler_grant (slot, decision, reserved, phase, issuer)
         VALUES (1, $1, $2, 'issued', $3)",
    )
    .bind(grant.encode_to_vec())
    .bind(&grant.target_run)
    .bind(i64::from(std::process::id()))
    .execute(&mut db)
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
    let (stored, bytes, phase) = snapshot(&mut db).await?;
    if &stored != grant || phase != from {
        return Err(Error::invalid_argument("inactive scheduler claim"));
    }
    if committed_fixture() {
        let owner = i64::from(std::process::id());
        let winner: i32 =
            sqlx::query_scalar("SELECT winner FROM eval_scheduler_grant WHERE slot=1")
                .fetch_one(&mut db)
                .await
                .map_err(unavailable)?;
        if to == "resumed" {
            if !confirm(&mut db, &bytes, &grant.target_run, 2, owner, winner).await? {
                return Err(Error::invalid_argument("inactive scheduler claim"));
            }
            return Ok(());
        }
        let issuer: i64 = sqlx::query_scalar(
            "SELECT issuer FROM eval_scheduler_grant WHERE slot=1 AND epoch=1
             AND holder=issuer AND deadline <= clock_timestamp()",
        )
        .fetch_one(&mut db)
        .await
        .map_err(unavailable)?;
        if confirm(&mut db, &bytes, &grant.target_run, 1, issuer, winner).await? {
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
        .execute(&mut db)
        .await
        .map_err(unavailable)?;
        if result.rows_affected() != 1
            || confirm(&mut db, &bytes, &grant.target_run, 1, owner, winner).await?
            || confirm(&mut db, &bytes, &grant.target_run, 2, issuer, winner).await?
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
    .execute(&mut db)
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
