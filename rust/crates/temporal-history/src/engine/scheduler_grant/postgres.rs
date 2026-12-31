//! One row in the disposable candidate database. No local authorization
//! survives a process change. Each transition compares the original bytes
//! as well as the phase so a replaced decision cannot inherit a claim.
use super::*;
use sqlx::Connection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgSslMode};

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

pub(super) async fn advance(grant: &Grant, from: &str, to: &str) -> Result<()> {
    let mut db = connect().await?;
    let (stored, bytes, phase) = snapshot(&mut db).await?;
    if &stored != grant || phase != from {
        return Err(Error::invalid_argument("inactive scheduler claim"));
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
    } else {
        advance(&grant, "issued", "claimed").await?;
        if !committed_fixture() && std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("hold") {
            std::future::pending::<()>().await;
        }
    }
    Ok(grant.target_run)
}
