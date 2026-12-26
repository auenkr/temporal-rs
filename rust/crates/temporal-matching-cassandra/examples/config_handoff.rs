use base64::{Engine, engine::general_purpose::STANDARD};
use scylla::statement::{Consistency, SerialConsistency};
use std::time::Duration;
use temporal_config::{Cassandra, CassandraConsistencySettings, CassandraStoreConsistency, Tls};
use temporal_persistence::PersistenceError;

#[tokio::main]
async fn main() {
    let mode = std::env::args().nth(1).unwrap();
    let dir = std::env::var("TLS_DIR").unwrap();
    let path = |name: &str| format!("{dir}/{name}");
    let data = |name: &str| STANDARD.encode(std::fs::read(path(name)).unwrap());
    let mut tls = Tls {
        enabled: true,
        enable_host_verification: true,
        server_name: "cassandra.test".into(),
        ca_file: path("ca.pem"),
        cert_file: path("client.pem"),
        key_file: path("client.key"),
        ..Default::default()
    };
    let mut config = Cassandra {
        hosts: "127.0.0.1".into(),
        port: 9142,
        keyspace: "matching_test".into(),
        max_conns: 2,
        connect_timeout: Duration::from_secs(3).into(),
        timeout: Duration::from_secs(4).into(),
        disable_initial_host_lookup: true,
        consistency: Some(CassandraStoreConsistency {
            default: Some(CassandraConsistencySettings {
                consistency: if mode == "two" { "TWO" } else { "local_one" }.into(),
                serial_consistency: "serial".into(),
            }),
        }),
        ..Default::default()
    };
    match mode.as_str() {
        "data" => {
            tls = Tls {
                enabled: true,
                enable_host_verification: true,
                server_name: "127.0.0.1".into(),
                ca_data: data("ca.pem"),
                cert_data: data("client.pem"),
                key_data: data("client.key"),
                ..Default::default()
            }
        }
        "wrong-name" => tls.server_name = "wrong.test".into(),
        "wrong-ca" => tls.ca_file = path("unrelated.pem"),
        "missing-client" => {
            tls.cert_file.clear();
            tls.key_file.clear();
        }
        "write-timeout" => config.write_timeout = Duration::from_secs(2).into(),
        "wrong-dc" => {
            config.disable_initial_host_lookup = false;
            config.datacenter = "absent".into();
        }
        "files" | "two" => (),
        _ => panic!("unknown control"),
    }
    config.tls = Some(tls);
    let result = temporal_matching_cassandra::connect(&config).await;
    match mode.as_str() {
        "files" | "data" => {
            let session = result.unwrap();
            let profile = session.get_default_execution_profile_handle().to_profile();
            assert_eq!(profile.get_consistency(), Consistency::LocalOne);
            assert_eq!(
                profile.get_serial_consistency(),
                Some(SerialConsistency::Serial)
            );
            assert_eq!(profile.get_request_timeout(), Some(Duration::from_secs(4)));
        }
        "write-timeout" => assert!(matches!(result, Err(PersistenceError::Unimplemented(_)))),
        _ => match result {
            Err(PersistenceError::Unavailable(reason)) => println!("{mode}: {reason}"),
            _ => panic!("expected driver failure: {mode}"),
        },
    }
}
