//! A single session spans the TTL probe and all three ring states.
use scylla::client::{execution_profile::ExecutionProfile, session_builder::SessionBuilder};
use scylla::statement::{Consistency, SerialConsistency};
use std::{
    io::{self, BufRead, Write},
    sync::Arc,
    time::Duration,
};
use temporal_matching_cassandra::cluster::CassandraCluster;
use temporal_persistence::{
    PersistenceError,
    manager::{Calls, cluster_metadata::ClusterMetadataManager},
    store::ClusterMetadataStore,
    time,
    types::*,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let profile = ExecutionProfile::builder()
        .consistency(Consistency::LocalQuorum)
        .serial_consistency(Some(SerialConsistency::LocalSerial))
        .request_timeout(Some(Duration::from_secs(10)))
        .build();
    let session = SessionBuilder::new()
        .known_node(std::env::var("SEED")? + ":9042")
        .default_execution_profile_handle(profile.into_handle())
        .build()
        .await?;
    session.use_keyspace("matching_test", false).await?;
    let store = Arc::new(CassandraCluster::new(Arc::new(session)));
    let manager = ClusterMetadataManager::new(store.clone(), Calls::default(), "probe".into());
    let start = time::now();
    let write = |id: u8, port: u16, ttl: u64| UpsertClusterMembershipRequest {
        role: ServiceType::Matching,
        host_id: vec![id; 16],
        rpc_address: "127.0.0.1".parse().unwrap(),
        rpc_port: port,
        session_start: start,
        record_expiry: Duration::from_secs(ttl),
    };
    for line in io::stdin().lock().lines() {
        let line = line?;
        let expected = match line.as_str() {
            "ready" => vec![],
            "initial" => {
                for id in [3, 4] {
                    store
                        .upsert_cluster_membership(&write(id, id.into(), 10))
                        .await?;
                }
                vec![1, 2, 3, 4]
            }
            "renew" => {
                store.upsert_cluster_membership(&write(2, 12, 16)).await?;
                vec![1, 12, 13, 4]
            }
            "survived" => vec![12, 13],
            "expired" => vec![],
            "before-loss-write" | "before-recovery-write" => {
                let v = if line == "before-loss-write" { 2 } else { 4 };
                let row = manager.get_current_cluster_metadata().await?;
                assert_eq!(row.version, v);
                assert_eq!(row.metadata.cluster_address, format!("rust-{v}"));
                vec![4999 + v as u16, 5999 + v as u16]
            }
            phase => {
                let v: i64 = phase.parse()?;
                let mut row = manager.get_current_cluster_metadata().await?;
                assert_eq!(row.version, v);
                assert_eq!(row.metadata.cluster_address, format!("go-{v}"));
                row.metadata.cluster_address = format!("rust-{}", v + 1);
                assert!(manager.save_cluster_metadata("probe", &row).await?);
                let stale = SaveClusterMetadataRequest {
                    cluster_name: "probe".into(),
                    cluster_metadata: row.metadata.to_blob()?,
                    version: v,
                };
                assert!(matches!(
                    store.save_cluster_metadata(&stale).await,
                    Err(PersistenceError::Unavailable(_))
                ));
                store
                    .upsert_cluster_membership(&write(6, 6000 + v as u16, 900))
                    .await?;
                vec![5000 + v as u16, 6000 + v as u16]
            }
        };
        let members = store
            .get_cluster_members(&GetClusterMembersRequest {
                role_equals: ServiceType::Matching,
                ..Default::default()
            })
            .await?
            .active_members;
        let mut ports: Vec<_> = members.iter().map(|m| m.rpc_port).collect();
        ports.sort_unstable();
        let mut expected = expected;
        expected.sort_unstable();
        assert_eq!(ports, expected);
        println!("{line}");
        io::stdout().flush()?;
    }
    Ok(())
}
