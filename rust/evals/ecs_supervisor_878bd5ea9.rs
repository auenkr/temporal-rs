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
            "release" => {
                "UPDATE eval_admission SET owner=NULL, backend=NULL WHERE singleton AND NOT child_pending AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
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
