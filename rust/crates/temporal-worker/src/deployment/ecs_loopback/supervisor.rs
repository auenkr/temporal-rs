//! Opt-in admission for cooperating loopback supervisors. The caller owns
//! child lifecycle and quiescence. Never release on disconnect or timeout.
use super::connect;
use sqlx::{Connection, PgConnection};
use std::{net::SocketAddr, time::Duration};

pub enum Action {
    Acquire,
    Check,
    Reserve,
    Register(u32),
    /// Caller has positively confirmed termination of the reserved child.
    Stopped,
    /// External process owner has joined the old supervisor and positively
    /// reaped this child. Clear only its reservation, never release the epoch.
    ResolveReaped {
        owner: String,
        epoch: i64,
        pid: u32,
    },
    Release,
    /// Explicit intervention after joining the prior supervisor and its child.
    Recover {
        owner: String,
        epoch: i64,
    },
}

/// One owner and connection. Discard the session on any uncertain outcome.
pub struct Session {
    db: PgConnection,
    owner: String,
    epoch: i64,
}

impl Session {
    pub async fn open(addr: SocketAddr) -> Result<Self, sqlx::Error> {
        if !addr.ip().is_loopback() {
            return Err(sqlx::Error::Protocol("expected loopback".into()));
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            let mut db = connect(addr).await?;
            initialize_receipts(&mut db).await?;
            Ok(Self {
                db,
                owner: uuid::Uuid::new_v4().to_string(),
                epoch: 0,
            })
        })
        .await
        .map_err(|_| sqlx::Error::PoolTimedOut)?
    }

    pub async fn apply(&mut self, action: Action) -> Result<&'static str, sqlx::Error> {
        tokio::time::timeout(Duration::from_secs(3), self.transition(action))
            .await
            .map_err(|_| sqlx::Error::PoolTimedOut)?
    }

    async fn transition(&mut self, action: Action) -> Result<&'static str, sqlx::Error> {
        let sql = match action {
            Action::ResolveReaped { owner, epoch, pid } => {
                let resolved = sqlx::query(
                    r#"
                    UPDATE eval_admission SET child_pending=false, child_pid=NULL
                     WHERE singleton AND owner=$1 AND epoch=$2 AND epoch>0
                       AND child_pending AND child_pid=$3 AND child_pid>0
                       AND backend IS NOT NULL AND NOT EXISTS (
                           SELECT FROM pg_stat_activity WHERE pid=eval_admission.backend)
                       AND NOT EXISTS (SELECT FROM eval_ecs_claims)
                    "#,
                )
                .bind(owner)
                .bind(epoch)
                .bind(i64::from(pid))
                .execute(&mut self.db)
                .await?;
                return Ok(if resolved.rows_affected() == 1 {
                    "ok"
                } else {
                    "denied"
                });
            }
            Action::Acquire => {
                "UPDATE eval_admission SET owner=$1, epoch=epoch+1, backend=pg_backend_pid() WHERE singleton AND NOT child_pending AND owner IS NULL AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
            }
            Action::Reserve => {
                "UPDATE eval_admission SET child_pending=true WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT child_pending AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
            }
            Action::Register(_) => {
                "UPDATE eval_admission SET child_pid=$3 WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND child_pending AND child_pid IS NULL RETURNING epoch"
            }
            Action::Stopped => {
                "UPDATE eval_admission SET child_pending=false,child_pid=NULL WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND child_pending RETURNING epoch"
            }
            Action::Check => {
                "SELECT epoch FROM eval_admission WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT EXISTS (SELECT FROM eval_ecs_claims)"
            }
            Action::Release => {
                return release_epoch(&mut self.db, &self.owner, self.epoch, false).await;
            }
            Action::Recover { owner, epoch } => {
                return release_epoch(&mut self.db, &owner, epoch, true).await;
            }
        };
        let mut statement = sqlx::query_scalar::<_, i64>(sql).bind(&self.owner);
        if !matches!(action, Action::Acquire) {
            statement = statement.bind(self.epoch);
        }
        if let Action::Register(pid) = action {
            statement = statement.bind(i64::from(pid));
        }
        match statement.fetch_optional(&mut self.db).await? {
            Some(epoch) => {
                self.epoch = epoch;
                Ok("ok")
            }
            None => Ok("denied"),
        }
    }
}

// Receipt and relinquishment commit together. A receipt is historical evidence
// only. It never grants the caller ownership or permits another launch.
async fn release_epoch(
    db: &mut PgConnection,
    owner: &str,
    epoch: i64,
    recovery: bool,
) -> Result<&'static str, sqlx::Error> {
    let result = sqlx::query(
        r#"
        WITH released AS (
            UPDATE eval_admission SET owner=NULL, backend=NULL
             WHERE singleton AND owner=$1 AND epoch=$2 AND NOT child_pending
               AND child_pid IS NULL AND NOT EXISTS (SELECT FROM eval_ecs_claims)
               AND (backend=pg_backend_pid() OR ($3 AND NOT EXISTS (
                    SELECT FROM pg_stat_activity WHERE pid=eval_admission.backend)))
             RETURNING epoch
        )
        INSERT INTO eval_releases(epoch,owner) SELECT epoch,$1 FROM released
    "#,
    )
    .bind(owner)
    .bind(epoch)
    .bind(recovery)
    .execute(&mut *db)
    .await?;
    if result.rows_affected() == 1 {
        return Ok("ok");
    }
    if recovery
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM eval_releases WHERE owner=$1 AND epoch=$2)",
        )
        .bind(owner)
        .bind(epoch)
        .fetch_one(&mut *db)
        .await?
    {
        return Ok("already-released");
    }
    Ok("denied")
}

// Add only the missing journal. Never synthesize a receipt from a free slot,
// reset ownership, or create an empty replacement for missing claim state.
async fn initialize_receipts(db: &mut PgConnection) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(127129, 1)")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT singleton,epoch,owner,backend,child_pending,child_pid FROM eval_admission WHERE singleton").fetch_one(&mut *tx).await?;
    sqlx::query("SELECT target,owner,operation FROM eval_ecs_claims LIMIT 0")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS eval_releases(epoch bigint PRIMARY KEY,owner text NOT NULL)",
    )
    .execute(&mut *tx)
    .await?;
    let compatible=sqlx::query_scalar::<_,bool>(r#"
        SELECT count(*)=2 AND bool_and(r.relkind='r' AND r.relpersistence='p'
            AND NOT r.relrowsecurity AND NOT r.relispartition
            AND a.attnotnull AND a.attgenerated='' AND a.attidentity='' AND (
            (a.attname='epoch' AND a.atttypid='bigint'::regtype AND EXISTS (
                SELECT FROM pg_constraint c WHERE c.conrelid=a.attrelid AND c.contype='p' AND NOT c.condeferrable AND c.conkey=ARRAY[a.attnum]))
            OR (a.attname='owner' AND a.atttypid='text'::regtype)))
        FROM pg_attribute a JOIN pg_class r ON r.oid=a.attrelid WHERE a.attrelid='eval_releases'::regclass AND a.attnum>0 AND NOT a.attisdropped
    "#).fetch_one(&mut *tx).await?;
    if !compatible {
        return Err(sqlx::Error::Protocol("unexpected receipt table".into()));
    }
    // Test barrier after transactional DDL and validation, before commit.
    #[cfg(test)]
    if std::env::var_os("INIT_BARRIER").is_some() {
        sqlx::query("SELECT pg_advisory_xact_lock(127129, 2)")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await
}
