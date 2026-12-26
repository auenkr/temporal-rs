use std::time::{Duration, Instant};
use temporal_config::{Cassandra, Tls};

#[tokio::main]
async fn main() {
    let transport = std::env::var("TRANSPORT").unwrap();
    let mode = std::env::var("MODE").unwrap();
    let tls = transport == "tls";
    let mut config = Cassandra {
        hosts: "127.0.0.1".into(),
        port: if tls { 9342 } else { 9242 },
        keyspace: "matching_test".into(),
        max_conns: 1,
        timeout: Duration::from_millis(1200).into(),
        write_timeout: Duration::from_millis(300).into(),
        tls: tls.then(|| Tls {
            enabled: true,
            enable_host_verification: true,
            server_name: "cassandra.test".into(),
            ca_file: "ca.pem".into(),
            cert_file: "client.pem".into(),
            key_file: "client.key".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    if matches!(mode.as_str(), "split" | "inherited") {
        config.write_timeout = Default::default();
    }
    let session = temporal_matching_cassandra::connect(&config).await.unwrap();
    let prefix = format!("rust-{transport}-{mode}");
    let blocked = matches!(mode.as_str(), "blocked" | "inherited");
    let count = if blocked { 2 } else { 1 };
    let mut calls = tokio::task::JoinSet::new();
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(count));
    for index in 0..count {
        let padding = if blocked || mode == "split" {
            "x".repeat(12 << 20)
        } else {
            String::new()
        };
        let query = format!(
            "/*probe:rust:{transport}:{mode}:{index}*/ SELECT key FROM system.local /*{padding}*/"
        );
        let client = session.clone();
        let barrier = gate.clone();
        calls.spawn(async move {
            barrier.wait().await;
            let start = Instant::now();
            let result = client.query_unpaged(query, ()).await;
            (index, start.elapsed(), result.map(|_| ()))
        });
    }
    while let Some(result) = calls.join_next().await {
        let (index, elapsed, outcome) = result.unwrap();
        println!("{prefix}-{index} elapsed={elapsed:?} {outcome:?}");
        if blocked {
            let error = outcome.unwrap_err();
            assert!(
                error.to_string().contains("CQL socket write deadline"),
                "{error}"
            );
            let expected = if mode == "inherited" { 1200 } else { 300 };
            assert!((expected - 50..expected + 600).contains(&elapsed.as_millis()));
        } else if mode == "slow" || mode == "split" {
            outcome.unwrap();
            assert!(elapsed >= Duration::from_millis(if mode == "slow" { 600 } else { 1450 }));
        } else {
            assert!(matches!(
                outcome,
                Err(scylla::errors::ExecutionError::LastAttemptError(
                    scylla::errors::RequestAttemptError::ResponseTimeout(_)
                ))
            ));
            assert!((1100..1800).contains(&elapsed.as_millis()));
        }
    }
    std::fs::write(format!("{prefix}-returned"), []).unwrap();
    for _ in 0..100 {
        if session
            .query_unpaged("SELECT key FROM system.local", ())
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("session did not recover");
}
