// One session per supervisor. Never reconnect or clear ownership on error.
#[tokio::test]
#[ignore = "private supervised cutover only"]
async fn supervise_cutover() {
    use std::io::BufRead;
    let addr: SocketAddr = std::env::var("PG_CLAIMS").unwrap().parse().unwrap();
    assert!(addr.ip().is_loopback());
    let local = dispatch_lock();
    local.try_lock().unwrap();
    let owner = uuid::Uuid::new_v4().to_string();
    let mut db = connect(addr).await.unwrap();
    match tokio::time::timeout(Duration::from_secs(3), initialize_receipts(&mut db)).await {
        Ok(Ok(())) => (),
        Ok(Err(sqlx::Error::Protocol(reason))) if reason == "unexpected receipt table" => {
            println!("supervisor=incompatible");
            return;
        }
        failure => panic!("receipt initialization failed: {failure:?}"),
    }
    let mut epoch = 0_i64;
    let report = |status: &str| {
        println!("supervisor={status}");
        std::io::stdout().flush().unwrap();
    };
    let mut child: Option<std::process::Child> = None;
    report("online");
    for line in std::io::stdin().lock().lines() {
        let command = line.unwrap();
        if child.is_some() && matches!(command.as_str(), "go" | "rust" | "release" | "acquire") {
            report("denied");
            continue;
        }
        if command == "stop" {
            let Some(mut worker) = child.take() else {
                report("denied");
                continue;
            };
            worker.kill().unwrap();
            worker.wait().unwrap();
            if std::env::var_os("EXIT_AFTER_WAIT").is_some() {
                std::process::exit(85);
            }
        }
        if command == "release" || command == "recover" {
            // Recovery is a separate operator command after the driver has joined
            // the old supervisor and confirmed child absence for this epoch.
            let recovery = command == "recover";
            let (who, generation) = if recovery {
                (
                    std::env::var("RECOVER_OWNER").unwrap(),
                    std::env::var("RECOVER_EPOCH")
                        .unwrap()
                        .parse::<i64>()
                        .unwrap(),
                )
            } else {
                (owner.clone(), epoch)
            };
            match tokio::time::timeout(
                Duration::from_secs(3),
                release_epoch(&mut db, &who, generation, recovery),
            )
            .await
            {
                Ok(Ok(status)) => report(status),
                _ => {
                    report("unavailable");
                    return;
                }
            }
            continue;
        }
        // A returned epoch is bound to this process and database session.
        // Retain the previous token after release to exercise stale commands.
        let sql = match command.as_str() {
            "acquire" => {
                "UPDATE eval_admission SET owner=$1, epoch=epoch+1, backend=pg_backend_pid() WHERE singleton AND NOT child_pending AND owner IS NULL AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
            }
            "go" | "rust" => {
                "UPDATE eval_admission SET child_pending=true WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT child_pending AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
            }
            "stop" => {
                "UPDATE eval_admission SET child_pending=false,child_pid=NULL WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND child_pending RETURNING epoch"
            }
            "check" => {
                "SELECT epoch FROM eval_admission WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT EXISTS (SELECT FROM eval_ecs_claims)"
            }
            _ => panic!("unexpected command"),
        };
        let mut statement = sqlx::query_scalar::<_, i64>(sql).bind(&owner);
        if command != "acquire" {
            statement = statement.bind(epoch);
        }
        match tokio::time::timeout(Duration::from_secs(3), statement.fetch_optional(&mut db)).await
        {
            Ok(Ok(Some(value))) => {
                epoch = value;
                if matches!(command.as_str(), "go" | "rust") {
                    let fault = std::env::var("STARTUP_FAULT").unwrap_or_default();
                    if fault == "pending" {
                        std::process::exit(81);
                    }
                    let env = |k| std::env::var(k).unwrap();
                    let mut cmd = if command == "go" {
                        let mut cmd = std::process::Command::new(env("GO_PROBE"));
                        cmd.env_clear()
                            .args(["-test.run=^TestGoECSChild$", "-test.v"])
                            .env("IDENTITY", "go-replacement");
                        cmd
                    } else {
                        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
                        cmd.env_clear()
                            .args([
                                "--ignored",
                                "--exact",
                                "deployment::ecs_loopback::private_poll",
                                "--nocapture",
                            ])
                            .env("IDENTITY", "ecs-replacement")
                            .env("PG_CLAIMS", addr.to_string());
                        cmd
                    };
                    for key in ["PRIVATE_NS", "FRONTEND", "ENDPOINT"] {
                        cmd.env(key, env(key));
                    }
                    let spawned = cmd
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .spawn();
                    let Ok(worker) = spawned else {
                        // A failed exec cannot be used as permission to discard the reservation.
                        report("spawn-failed");
                        return;
                    };
                    if fault == "spawned" {
                        std::process::exit(83);
                    }
                    let register=sqlx::query("UPDATE eval_admission SET child_pid=$3 WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND child_pending AND child_pid IS NULL").bind(&owner).bind(epoch).bind(i64::from(worker.id())).execute(&mut db);
                    if !matches!(tokio::time::timeout(Duration::from_secs(3),register).await,Ok(Ok(result)) if result.rows_affected()==1)
                    {
                        // Registration can be ambiguous. A live process may still exist.
                        report("registration-unknown");
                        return;
                    }
                    if fault == "registered" {
                        std::process::exit(84);
                    }

                    report(&format!("child={}", worker.id()));
                    child = Some(worker);
                } else {
                    report("ok");
                }
            }
            Ok(Ok(None)) => report("denied"),
            _ => {
                report("unavailable");
                return;
            }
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
    if std::env::var_os("INIT_BARRIER").is_some() {
        sqlx::query("SELECT pg_advisory_xact_lock(127129, 2)")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await
}
