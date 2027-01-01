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
    report("online");
    for line in std::io::stdin().lock().lines() {
        let command = line.unwrap();
        // A returned epoch is bound to this process and database session.
        // Retain the previous token after release to exercise stale commands.
        let sql = match command.as_str() {
            "acquire" => {
                "UPDATE eval_admission SET owner=$1, epoch=epoch+1, backend=pg_backend_pid() WHERE singleton AND owner IS NULL AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
            }
            "check" => {
                "SELECT epoch FROM eval_admission WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT EXISTS (SELECT FROM eval_ecs_claims)"
            }
            "release" => {
                "UPDATE eval_admission SET owner=NULL, backend=NULL WHERE singleton AND owner=$1 AND epoch=$2 AND backend=pg_backend_pid() AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch"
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
                report("ok");
            }
            Ok(Ok(None)) => report("denied"),
            _ => {
                report("unavailable");
                return;
            }
        }
    }
}
