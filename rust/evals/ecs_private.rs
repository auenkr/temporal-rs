// Included only in the disabled-by-default loopback test module on Actions.
#[tokio::test]
#[ignore = "private temporaltest server"]
async fn private_poll() {
    let _dispatch = if std::env::var_os("CUTOVER_LOCK").is_some() {
        let file = dispatch_lock();
        file.try_lock_shared().expect("stock cutover in progress");
        Some(file)
    } else {
        None
    };
    use temporal_rpc::client::{Connection, Options, Target};
    use temporal_workflow::worker::{self, Frontend, WorkerConfig};
    let env = |key| std::env::var(key).unwrap();
    let addr: SocketAddr = env("FRONTEND").parse().unwrap();
    assert!(addr.ip().is_loopback());
    let ns = env("PRIVATE_NS");
    assert!(ns.starts_with("temporaltest-"));
    let mut registry = Registry::new();
    register_postgres(
        &mut registry,
        env("ENDPOINT").parse().unwrap(),
        env("PG_CLAIMS").parse().unwrap(),
    )
    .unwrap();
    let connection = Connection::new(Target::Host(addr.to_string()), Options::default()).unwrap();
    worker::run(
        Frontend::new(connection),
        WorkerConfig::new(&ns, "eval-ecs", &env("IDENTITY")),
        std::sync::Arc::new(registry),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
}

fn dispatch_lock() -> File {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(std::env::var_os("CUTOVER_LOCK").unwrap())
        .unwrap()
}

// The private driver stops scheduling and joins the old process first. Hold
// exclusive admission until the driver has also joined the stock Go process.
#[tokio::test]
#[ignore = "private planned cutover only"]
async fn cutover_ready() {
    use std::io::Read;
    let lock = dispatch_lock();
    if lock.try_lock().is_err() {
        println!("cutover=busy");
        return;
    }
    let addr: SocketAddr = std::env::var("PG_CLAIMS").unwrap().parse().unwrap();
    assert!(addr.ip().is_loopback());
    let check = async {
        let mut db = connect(addr).await?;
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT pg_is_in_recovery() AND NOT EXISTS (SELECT 1 FROM eval_ecs_claims)",
        )
        .fetch_one(&mut db)
        .await
    };
    match tokio::time::timeout(Duration::from_secs(3), check).await {
        Ok(Ok(true)) => {
            println!("cutover=ready");
            std::io::stdout().flush().unwrap();
            let mut release = [0];
            std::io::stdin().read_exact(&mut release).unwrap();
            assert_eq!(release, [1]);
        }
        Ok(Ok(false)) => println!("cutover=blocked"),
        _ => println!("cutover=unavailable"),
    }
}
