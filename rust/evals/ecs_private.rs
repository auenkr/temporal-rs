// Appended only to the disabled-by-default loopback test module on Actions.
#[tokio::test]
#[ignore = "private temporaltest server"]
async fn private_poll() {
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
