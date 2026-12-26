use scylla::statement::unprepared::Statement;
use std::time::{Duration, Instant};
use temporal_config::{Cassandra, Tls};

#[tokio::main]
async fn main() {
    let tls = std::env::var("TRANSPORT").unwrap() == "tls";
    let distinct = std::env::var("DEADLINE").unwrap() == "distinct";
    let config = Cassandra {
        hosts: "127.0.0.1".into(),
        port: if tls { 9342 } else { 9242 },
        keyspace: "matching_test".into(),
        max_conns: 1,
        timeout: Duration::from_millis(1200).into(),
        write_timeout: Duration::from_millis(if distinct { 300 } else { 0 }).into(),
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
    let session = temporal_matching_cassandra::connect(&config).await.unwrap();
    let mut query = Statement::new(format!(
        "/* probe */ SELECT key FROM system.local /*{}*/",
        "x".repeat(16 << 20)
    ));
    query.set_request_timeout(Some(Duration::from_secs(6)));
    std::fs::write("armed", []).unwrap();
    let start = Instant::now();
    let error = session.query_unpaged(query, ()).await.unwrap_err();
    let elapsed = start.elapsed();
    std::fs::remove_file("armed").unwrap();
    assert!(std::path::Path::new("stalled").exists());
    println!("Rust tls={tls} distinct={distinct} elapsed={elapsed:?}: {error}");
    assert!(error.to_string().contains("CQL socket write deadline"));
    let expected = if distinct { 300 } else { 1200 };
    assert!((expected - 50..expected + 600).contains(&elapsed.as_millis()));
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
    panic!("pool did not recover after partial frame");
}
