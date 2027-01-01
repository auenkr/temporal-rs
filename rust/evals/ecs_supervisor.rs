// One session per supervisor. Never reconnect or clear ownership on error.
#[tokio::test]
#[ignore = "private supervised cutover only"]
async fn supervise_cutover() {
    use std::io::BufRead;
    let addr: SocketAddr = std::env::var("PG_CLAIMS").unwrap().parse().unwrap();
    assert!(addr.ip().is_loopback());
    let local = dispatch_lock();
    local.try_lock().unwrap();
    use supervisor::{Action, Session};
    let mut session = match Session::open(addr).await {
        Ok(session) => session,
        Err(sqlx::Error::Protocol(reason)) if reason == "unexpected receipt table" => {
            println!("supervisor=incompatible");
            return;
        }
        Err(error) => panic!("receipt initialization failed: {error}"),
    };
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
        let action = match command.as_str() {
            "reserve-external" => Action::Reserve,
            _ if command.starts_with("register-external ") => {
                Action::Register(command.split_once(' ').unwrap().1.parse().unwrap())
            }
            _ if command.starts_with("resolve-reaped ") => {
                let mut fields = command.split_whitespace().skip(1);
                Action::ResolveReaped {
                    owner: fields.next().unwrap().to_owned(),
                    epoch: fields.next().unwrap().parse().unwrap(),
                    pid: fields.next().unwrap().parse().unwrap(),
                }
            }
            "acquire" => Action::Acquire,
            "go" | "rust" => Action::Reserve,
            "stop" => Action::Stopped,
            "check" => Action::Check,
            "release" => Action::Release,
            "recover" => Action::Recover {
                owner: std::env::var("RECOVER_OWNER").unwrap(),
                epoch: std::env::var("RECOVER_EPOCH").unwrap().parse().unwrap(),
            },
            _ => panic!("unexpected command"),
        };
        match session.apply(action).await {
            Ok("ok") => {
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
                    if !matches!(session.apply(Action::Register(worker.id())).await, Ok("ok")) {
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
            Ok(status) => report(status),
            _ => {
                report("unavailable");
                return;
            }
        }
    }
}
